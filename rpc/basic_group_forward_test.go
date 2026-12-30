package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestBasicGroupForwardOutAndIn(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := t.Context()

	// Alice sends a document into the group, then forwards a group message out to Carol.
	docMsg := updatesMessages(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "shared.bin"), Message: "group-doc", RandomID: nextReplyRandom(),
	}))[0]
	docTL := docMsg.Media.(*tg.MessageMediaDocument).Document.(*tg.Document)

	forwardOut := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{docMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(f.carol),
	})
	outMsgs := updatesMessages(t, forwardOut)
	if len(outMsgs) != 1 || outMsgs[0].Media == nil {
		t.Fatalf("forward out from group = %+v", outMsgs)
	}
	fwd, hasFwd := outMsgs[0].GetFwdFrom()
	if !hasFwd {
		t.Fatalf("forward out missing author: %+v", outMsgs[0])
	}
	if from, ok := fwd.FromID.(*tg.PeerUser); !ok || from.UserID == 0 {
		t.Fatalf("forward out missing author peer: %+v", fwd)
	}
	forwardedDoc := outMsgs[0].Media.(*tg.MessageMediaDocument).Document.(*tg.Document)
	replyRPC(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: forwardedDoc.ID, AccessHash: forwardedDoc.AccessHash, FileReference: forwardedDoc.FileReference},
		Limit:    1 << 20,
	})

	// Carol (outsider) cannot forward a group message out, even knowing its ID.
	_, err := callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{docMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(f.alice),
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	// Forward a private message into the group.
	privateMsg := updatesMessages(t, replyRPC(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(f.bob), Message: "from-carol", RandomID: nextReplyRandom(),
	}))[0]
	forwardInRandom := nextReplyRandom()
	forwardIn := replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(f.carol), ID: []int{privateMsg.ID}, RandomID: []int64{forwardInRandom},
		ToPeer: f.peer(),
	})
	inMsgs := updatesMessages(t, forwardIn)
	if len(inMsgs) != 1 || inMsgs[0].Message != "from-carol" {
		t.Fatalf("forward into group = %+v", inMsgs)
	}
	inFwd, hasInFwd := inMsgs[0].GetFwdFrom()
	if !hasInFwd {
		t.Fatalf("forward into group missing fwd_from: %+v", inMsgs[0])
	}
	if from, ok := inFwd.FromID.(*tg.PeerUser); !ok || from.UserID != f.carol.ID {
		t.Fatalf("forward into group author = %#v, want carol %d", inFwd.FromID, f.carol.ID)
	}
	if inMsgs[0].PeerID.(*tg.PeerChat).ChatID != f.chatID {
		t.Fatalf("forward into group peer = %+v", inMsgs[0].PeerID)
	}
	// Alice sees the forwarded message and can download the forwarded group file.
	aliceHist := historyMessageTexts(t, replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 20,
	}))
	if !historyContains(aliceHist, "from-carol") {
		t.Fatalf("group history missing forwarded message: %v", aliceHist)
	}
	// Replaying the same forward into the group includes the chat entity.
	replayIn, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(f.carol), ID: []int{privateMsg.ID}, RandomID: []int64{forwardInRandom},
		ToPeer: f.peer(),
	})
	if err != nil {
		t.Fatalf("replay forward into group: %v", err)
	}
	if ups, ok := replayIn.(*tg.Updates); !ok || len(ups.Chats) != 1 {
		t.Fatalf("replay forward into group missing chats: %+v", replayIn)
	}
	replyRPC(t, f.d, testSession(f.carol.ID), &tg.UploadGetFileRequest{
		Location: &tg.InputDocumentFileLocation{ID: docTL.ID, AccessHash: docTL.AccessHash, FileReference: docTL.FileReference},
		Limit:    1 << 20,
	})

	// Outsider cannot forward into the group.
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(f.carol), ID: []int{privateMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: f.peer(),
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	// Forwarding with InputPeerEmpty resolves sources through visible messages.
	emptyOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerEmpty{}, ID: []int{docMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(f.carol),
	})
	if len(updatesMessages(t, emptyOut)) != 1 {
		t.Fatal("forward with InputPeerEmpty failed")
	}
	// Forwarding a group message into Saved Messages records the group as saved_from_peer.
	savedOut := updatesMessages(t, replyRPC(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{docMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: &tg.InputPeerSelf{},
	}))
	if len(savedOut) != 1 {
		t.Fatalf("forward group into saved = %+v", savedOut)
	}
	savedFwd, ok := savedOut[0].GetFwdFrom()
	if !ok {
		t.Fatalf("saved group forward missing fwd_from: %+v", savedOut[0])
	}
	savedPeer, ok := savedFwd.GetSavedFromPeer()
	if !ok {
		t.Fatalf("saved group forward missing saved_from_peer: %+v", savedFwd)
	}
	if p, ok := savedPeer.(*tg.PeerChat); !ok || p.ChatID != f.chatID {
		t.Fatalf("saved_from_peer = %#v, want chat %d", savedPeer, f.chatID)
	}

	// Protected group blocks forwarding its messages out.
	if err := f.st.SetBasicGroupNoForwards(ctx, f.alice.ID, f.groupID, true); err != nil {
		t.Fatalf("enable noforwards: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{docMsg.ID}, RandomID: []int64{nextReplyRandom()},
		ToPeer: peerOf(f.carol),
	})
	requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")

}
