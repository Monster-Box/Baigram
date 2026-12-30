package rpc

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func historyMessageTexts(t *testing.T, out layerx.Out) []string {
	t.Helper()
	var msgs []tg.MessageClass
	switch v := out.(type) {
	case *tg.MessagesMessagesSlice:
		msgs = v.Messages
	case *tg.MessagesMessages:
		msgs = v.Messages
	default:
		t.Fatalf("getHistory returned %T", out)
	}
	texts := make([]string, 0, len(msgs))
	for _, m := range msgs {
		switch msg := m.(type) {
		case *tg.Message:
			texts = append(texts, msg.Message)
		case *tg.MessageService:
			texts = append(texts, "SERVICE")
		}
	}
	return texts
}

func historyContains(texts []string, want string) bool {
	for _, s := range texts {
		if s == want {
			return true
		}
	}
	return false
}

func TestBasicGroupInviteLinkHidesPreJoinHistory(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	oldDoc := f.uploadedDoc(t, f.alice, "old.bin")
	old := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: oldDoc, Message: "old-with-doc", RandomID: nextReplyRandom(),
	})
	oldDocMsg := updatesMessages(t, old)[0]
	oldDocTL := oldDocMsg.Media.(*tg.MessageMediaDocument).Document.(*tg.Document)
	oldLoc := &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: oldDocTL.ID, AccessHash: oldDocTL.AccessHash, FileReference: oldDocTL.FileReference},
		Limit:    1 << 20,
	}
	f.sendText(t, f.alice, "old2")

	invite, err := f.st.GetBasicGroupDefaultInvite(ctx, f.groupID)
	if err != nil || invite == nil {
		t.Fatalf("default invite: %v, %+v", err, invite)
	}
	callRPCAsWire(t, f.d, testSession(f.carol.ID), &tg.MessagesImportChatInviteRequest{Hash: invite.Key})

	texts := historyMessageTexts(t, replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 20,
	}))
	if len(texts) != 1 || texts[0] != "SERVICE" {
		t.Fatalf("new member history = %v, want only join service message", texts)
	}
	byID, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: int(oldDocMsg.ID)}},
	})
	if err != nil {
		t.Fatalf("getMessages: %v", err)
	}
	gotByID := byID.(*tg.MessagesMessages).Messages
	if len(gotByID) != 1 {
		t.Fatalf("getMessages returned %d messages, want 1 empty", len(gotByID))
	}
	if _, empty := gotByID[0].(*tg.MessageEmpty); !empty {
		t.Fatalf("new member can fetch pre-join message: %+v", gotByID[0])
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), oldLoc)
	requireRPCError(t, err, "FILE_ID_INVALID")

	search := replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesSearchRequest{
		Peer: f.peer(), Filter: &tg.InputMessagesFilterEmpty{}, Q: "old2", Limit: 10,
	})
	if len(historyMessageTexts(t, search)) != 0 {
		t.Fatal("new member can search pre-join messages")
	}

	f.sendText(t, f.alice, "after-join")
	texts = historyMessageTexts(t, replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 20,
	}))
	if !historyContains(texts, "after-join") || historyContains(texts, "old2") || historyContains(texts, "old-with-doc") {
		t.Fatalf("new member history after new message = %v", texts)
	}
}

func TestBasicGroupInviteUserFwdLimit(t *testing.T) {
	f := newBasicGroupFixture(t)

	for i := 1; i <= 5; i++ {
		f.sendText(t, f.alice, "m"+string(rune('0'+i)))
	}

	// fwd_limit=2 shares only the last two messages.
	callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, FwdLimit: 2,
	})
	texts := historyMessageTexts(t, replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 20,
	}))
	for _, want := range []string{"m4", "m5", "SERVICE"} {
		if !historyContains(texts, want) {
			t.Fatalf("shared history missing %q: %v", want, texts)
		}
	}
	for _, hidden := range []string{"m1", "m2", "m3"} {
		if historyContains(texts, hidden) {
			t.Fatalf("shared history leaked %q: %v", hidden, texts)
		}
	}

	// fwd_limit above 100 is clamped; all five existing messages become visible.
	f2 := newBasicGroupFixture(t)
	for i := 1; i <= 5; i++ {
		f2.sendText(t, f2.alice, "n"+string(rune('0'+i)))
	}
	callRPCAsWire(t, f2.d, testSession(f2.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f2.chatID, UserID: &tg.InputUser{UserID: f2.carol.ID, AccessHash: f2.carol.AccessHash}, FwdLimit: 500,
	})
	texts = historyMessageTexts(t, replyRPC(t, f2.d, testSession(f2.carol.ID), &tg.MessagesGetHistoryRequest{
		Peer: f2.peer(), Limit: 20,
	}))
	for i := 1; i <= 5; i++ {
		want := "n" + string(rune('0'+i))
		if !historyContains(texts, want) {
			t.Fatalf("clamped fwd_limit history missing %q: %v", want, texts)
		}
	}

	// fwd_limit=0 shares nothing.
	f3 := newBasicGroupFixture(t)
	f3.sendText(t, f3.alice, "secret")
	callRPCAsWire(t, f3.d, testSession(f3.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f3.chatID, UserID: &tg.InputUser{UserID: f3.carol.ID, AccessHash: f3.carol.AccessHash},
	})
	texts = historyMessageTexts(t, replyRPC(t, f3.d, testSession(f3.carol.ID), &tg.MessagesGetHistoryRequest{
		Peer: f3.peer(), Limit: 20,
	}))
	if len(texts) != 1 || texts[0] != "SERVICE" || strings.Contains(texts[0], "secret") {
		t.Fatalf("fwd_limit=0 history = %v, want only service message", texts)
	}
}

// Clients don't call getHistory after messages.addChatUser, so the last 100
// shared messages must be delivered as NewMessage updates with the invited
// member's pts (both in the push and through getDifference).
func TestBasicGroupInviteUserFwdLimitPushUpdates(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()
	for i := 1; i <= 105; i++ {
		f.sendText(t, f.alice, fmt.Sprintf("m%03d", i))
	}
	prePts, _, _, err := f.st.GetUserState(ctx, f.carol.ID)
	if err != nil {
		t.Fatalf("GetUserState: %v", err)
	}
	var pushed *tg.Updates
	f.d.push = func(userID int64, obj bin.Object) int {
		if userID == f.carol.ID {
			if u, ok := obj.(*tg.Updates); ok {
				pushed = u
			}
		}
		return 1
	}
	callRPCAsWire(t, f.d, testSession(f.alice.ID), &tg.MessagesAddChatUserRequest{
		ChatID: f.chatID, UserID: &tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}, FwdLimit: 100,
	})
	if pushed == nil {
		t.Fatal("invited user received no updates")
	}
	var texts []string
	lastPts := 0
	for _, u := range pushed.Updates {
		nm, ok := u.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		if nm.Pts <= lastPts || nm.PtsCount != 1 {
			t.Fatalf("pts not strictly increasing: pts=%d count=%d last=%d", nm.Pts, nm.PtsCount, lastPts)
		}
		lastPts = nm.Pts
		switch msg := nm.Message.(type) {
		case *tg.Message:
			texts = append(texts, msg.Message)
		case *tg.MessageService:
			texts = append(texts, "SERVICE")
		default:
			texts = append(texts, "OTHER")
		}
	}
	if len(texts) != 101 || texts[0] != "m006" || texts[99] != "m105" || texts[100] != "SERVICE" {
		t.Fatalf("pushed shared messages = %v, want m006..m105 + SERVICE", texts)
	}
	if len(pushed.Users) < 2 {
		t.Fatalf("pushed updates missing user entities: %d", len(pushed.Users))
	}
	postPts, _, _, err := f.st.GetUserState(ctx, f.carol.ID)
	if err != nil {
		t.Fatalf("GetUserState: %v", err)
	}
	if postPts < prePts+101 {
		t.Fatalf("pts after invite = %d, want at least %d", postPts, prePts+101)
	}
	diffOut, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.UpdatesGetDifferenceRequest{Pts: prePts})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference = %T, want *tg.UpdatesDifference", diffOut)
	}
	diffTexts := make([]string, 0, len(diff.NewMessages))
	for _, m := range diff.NewMessages {
		switch msg := m.(type) {
		case *tg.Message:
			diffTexts = append(diffTexts, msg.Message)
		case *tg.MessageService:
			diffTexts = append(diffTexts, "SERVICE")
		}
	}
	if len(diffTexts) != 100 || diffTexts[0] != "m006" || diffTexts[99] != "m105" {
		t.Fatalf("getDifference shared messages = %v, want m006..m105", diffTexts)
	}
	diff2Out, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.UpdatesGetDifferenceRequest{Pts: diff.State.Pts})
	if err != nil {
		t.Fatalf("second getDifference: %v", err)
	}
	diff2, ok := diff2Out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("second getDifference = %T, want *tg.UpdatesDifference", diff2Out)
	}
	if len(diff2.NewMessages) != 1 {
		t.Fatalf("second getDifference = %d messages, want join service message", len(diff2.NewMessages))
	}
	if _, ok := diff2.NewMessages[0].(*tg.MessageService); !ok {
		t.Fatalf("second getDifference message = %T, want *tg.MessageService", diff2.NewMessages[0])
	}
}
