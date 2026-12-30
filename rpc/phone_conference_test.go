package rpc

import (
	"context"
	"encoding/binary"
	"net/url"
	"strings"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func cleanupConferenceFixture(t *testing.T, st *database.Store, users ...*database.User) {
	t.Helper()
	ph := make([]string, len(users))
	args := make([]any, len(users))
	for i, u := range users {
		ph[i] = "?"
		args[i] = u.ID
	}
	in := "(" + strings.Join(ph, ",") + ")"
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = st.DB.ExecContext(ctx, `DELETE b FROM group_call_chain_blocks b JOIN group_calls c ON c.call_id=b.call_id WHERE c.creator_user_id IN `+in, args...)
		_, _ = st.DB.ExecContext(ctx, `DELETE i FROM group_call_invites i JOIN group_calls c ON c.call_id=i.call_id WHERE c.creator_user_id IN `+in, args...)
		_, _ = st.DB.ExecContext(ctx, `DELETE p FROM group_call_participants p JOIN group_calls c ON c.call_id=p.call_id WHERE c.creator_user_id IN `+in, args...)
		_, _ = st.DB.ExecContext(ctx, `DELETE o FROM group_call_participant_overrides o JOIN group_calls c ON c.call_id=o.call_id WHERE c.creator_user_id IN `+in, args...)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM group_calls WHERE creator_user_id IN `+in, args...)
	})
}

func conferenceTestBlock(constructor uint32, suffix string) []byte {
	block := make([]byte, 4+len(suffix))
	binary.LittleEndian.PutUint32(block[:4], constructor)
	copy(block[4:], suffix)
	return block
}

func conferenceTestConstructor(block []byte) uint32 {
	if len(block) < 4 {
		return 0
	}
	return binary.LittleEndian.Uint32(block[:4])
}

func conferenceSlugFromLink(t *testing.T, link string) string {
	t.Helper()
	u, err := url.Parse(link)
	if err != nil {
		t.Fatalf("parse invite link %q: %v", link, err)
	}
	slug := u.Query().Get("slug")
	if slug == "" {
		t.Fatalf("invite link %q missing slug", link)
	}
	return slug
}

func createConferenceForTest(t *testing.T, d *Dispatcher, sess *mtp.Session, randomID int, join bool) (*tg.GroupCall, *tg.Updates) {
	t.Helper()
	req := &tg.PhoneCreateConferenceCallRequest{RandomID: randomID, Join: join}
	if join {
		req.SetParams(groupCallTestJoinParams(t, 9300+randomID))
	}
	out, err := replyRPCErr(t, d, sess, req)
	if err != nil {
		t.Fatalf("createConferenceCall: %v", err)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("createConferenceCall result = %T", out)
	}
	upd, ok := findCallUpdate[*tg.UpdateGroupCall](updates)
	if !ok {
		t.Fatalf("createConferenceCall missing UpdateGroupCall: %#v", updates.Updates)
	}
	call, ok := upd.Call.(*tg.GroupCall)
	if !ok {
		t.Fatalf("createConferenceCall call = %T", upd.Call)
	}
	return call, updates
}

func joinConferenceForTest(t *testing.T, d *Dispatcher, sess *mtp.Session, callRef tg.InputGroupCallClass, ssrc int, block []byte) (*tg.Updates, error) {
	t.Helper()
	req := &tg.PhoneJoinGroupCallRequest{
		Call:   callRef,
		JoinAs: &tg.InputPeerSelf{},
		Params: groupCallTestJoinParams(t, ssrc),
	}
	if block != nil {
		req.SetBlock(block)
	}
	out, err := replyRPCErr(t, d, sess, req)
	if err != nil {
		return nil, err
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("joinGroupCall result = %T", out)
	}
	return updates, nil
}

func TestConferenceCreateExportAndJoin(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	call, createUpdates := createConferenceForTest(t, env.d, env.callerSess, 42, false)
	if !call.Conference || !call.Creator || call.InviteLink == "" || !strings.Contains(call.InviteLink, "/call/") || !strings.Contains(call.InviteLink, "slug=") {
		t.Fatalf("created conference = %+v", call)
	}
	if upd, ok := findCallUpdate[*tg.UpdateGroupCall](createUpdates); !ok || upd.Peer != nil {
		t.Fatalf("conference create update peer = %+v", upd)
	}
	slug := conferenceSlugFromLink(t, call.InviteLink)

	// Get by slug and by id/access_hash.
	getOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallSlug{Slug: slug}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("getGroupCall by slug: %v", err)
	}
	got := getOut.(*tg.PhoneGroupCall)
	if gc, ok := got.Call.(*tg.GroupCall); !ok || gc.ID != call.ID || !gc.Conference {
		t.Fatalf("get by slug call = %#v", got.Call)
	}
	if len(got.Chats) != 0 {
		t.Fatalf("conference chats = %#v, want empty", got.Chats)
	}

	// Export returns the canonical conference link.
	exportOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneExportGroupCallInviteRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
	})
	if err != nil {
		t.Fatalf("exportGroupCallInvite: %v", err)
	}
	exported := exportOut.(*tg.PhoneExportedGroupCallInvite)
	if exported.Link != call.InviteLink {
		t.Fatalf("exported link = %q, want %q", exported.Link, call.InviteLink)
	}

	// random_id makes createConferenceCall idempotent.
	again, _ := createConferenceForTest(t, env.d, env.callerSess, 42, false)
	if again.ID != call.ID {
		t.Fatalf("repeated create id = %d, want %d", again.ID, call.ID)
	}

	// Create+join in one RPC returns the connection and self participant.
	joinedCall, joinedUpdates := createConferenceForTest(t, env.d, env.callerSess, 43, true)
	if joinedCall.ID == call.ID {
		t.Fatal("new random_id reused an existing conference")
	}
	if _, ok := findCallUpdate[*tg.UpdateGroupCallConnection](joinedUpdates); !ok {
		t.Fatal("createConferenceCall(join=true) missing connection update")
	}
	if parts, ok := findCallUpdate[*tg.UpdateGroupCallParticipants](joinedUpdates); !ok || len(parts.Participants) != 1 || !parts.Participants[0].Self {
		t.Fatalf("createConferenceCall(join=true) participants = %#v", parts)
	}

	// Store lookup by invite message requires a real invite; bogus msg id is invalid.
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallInviteMessage{MsgID: 999999}, Limit: 10,
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("get by bogus invite message err = %v, want GROUPCALL_INVALID", err)
	}
}

func TestConferenceInviteFlowAndAuthorization(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	alice, bob, carol := env.caller, env.callee, env.other
	call, _ := createConferenceForTest(t, env.d, env.callerSess, 88, false)
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	slug := conferenceSlugFromLink(t, call.InviteLink)

	// Outsider (carol) cannot read or mutate the conference by id/access_hash.
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneGetGroupCallRequest{Call: input, Limit: 10}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider getGroupCall err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneInviteConferenceCallParticipantRequest{
		Call: input, UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider invite err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash + 1}, Limit: 10,
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("bad access hash err = %v, want GROUPCALL_INVALID", err)
	}
	// Self invite is invalid.
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneInviteConferenceCallParticipantRequest{
		Call: input, UserID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
	}); !isRPCError(err, 400, "USER_ID_INVALID") {
		t.Fatalf("self invite err = %v, want USER_ID_INVALID", err)
	}

	// Alice invites Bob: private service message with messageActionConferenceCall.
	inviteReq := &tg.PhoneInviteConferenceCallParticipantRequest{
		Call: input, UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	}
	inviteReq.SetVideo(true)
	inviteOut, err := replyRPCErr(t, env.d, env.callerSess, inviteReq)
	if err != nil {
		t.Fatalf("invite bob: %v", err)
	}
	inviteUpdates := inviteOut.(*tg.Updates)
	msgUpd, ok := findCallUpdate[*tg.UpdateNewMessage](inviteUpdates)
	if !ok {
		t.Fatalf("invite response missing UpdateNewMessage: %#v", inviteUpdates.Updates)
	}
	svc, ok := msgUpd.Message.(*tg.MessageService)
	if !ok {
		t.Fatalf("invite message = %T, want MessageService", msgUpd.Message)
	}
	action, ok := svc.Action.(*tg.MessageActionConferenceCall)
	if !ok {
		t.Fatalf("invite action = %T, want MessageActionConferenceCall", svc.Action)
	}
	if action.CallID != call.ID || !action.Video {
		t.Fatalf("invite action = %+v", action)
	}
	peers, _ := action.GetOtherParticipants()
	if len(peers) != 1 {
		t.Fatalf("invite other participants = %#v", peers)
	}
	if pu, ok := peers[0].(*tg.PeerUser); !ok || pu.UserID != alice.ID {
		t.Fatalf("invite other participant = %#v, want alice", peers[0])
	}

	// Bob sees the same invite in private history with alice.
	bobHistOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.MessagesGetHistoryRequest{
		Peer: &tg.InputPeerUser{UserID: alice.ID, AccessHash: alice.AccessHash}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("bob getHistory: %v", err)
	}
	bobHist := bobHistOut.(*tg.MessagesMessagesSlice)
	if len(bobHist.Messages) != 1 {
		t.Fatalf("bob history len=%d, want 1 invite", len(bobHist.Messages))
	}
	bobSvc, ok := bobHist.Messages[0].(*tg.MessageService)
	if !ok || bobSvc.ID != svc.ID {
		t.Fatalf("bob history message = %#v, want invite %d", bobHist.Messages[0], svc.ID)
	}

	// Exact replay returns the same message id/pts and does not fan out again.
	env.log.reset()
	replayOut, err := replyRPCErr(t, env.d, env.callerSess, inviteReq)
	if err != nil {
		t.Fatalf("replay invite: %v", err)
	}
	replayUpdates := replayOut.(*tg.Updates)
	replayMsgUpd, ok := findCallUpdate[*tg.UpdateNewMessage](replayUpdates)
	if !ok {
		t.Fatal("replay missing UpdateNewMessage")
	}
	replaySvc := replayMsgUpd.Message.(*tg.MessageService)
	if replaySvc.ID != svc.ID || replayMsgUpd.Pts != msgUpd.Pts {
		t.Fatalf("replay message id/pts = %d/%d, want %d/%d", replaySvc.ID, replayMsgUpd.Pts, svc.ID, msgUpd.Pts)
	}
	if _, ok := findCallUpdate[*tg.UpdateMessageID](replayUpdates); !ok {
		t.Fatal("replay missing UpdateMessageID")
	}
	for _, rec := range env.log.userPushes() {
		if rec.userID == bob.ID {
			t.Fatalf("replay must not push another invite to bob: %+v", rec)
		}
	}
	// Conflicting replay (different video flag) is RANDOM_ID_DUPLICATE.
	conflictReq := &tg.PhoneInviteConferenceCallParticipantRequest{
		Call: input, UserID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	}
	if _, err := replyRPCErr(t, env.d, env.callerSess, conflictReq); !isRPCError(err, 400, "RANDOM_ID_DUPLICATE") {
		t.Fatalf("conflicting invite err = %v, want RANDOM_ID_DUPLICATE", err)
	}

	// Bob resolves the conference through the invite message and joins.
	bobGetOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallInviteMessage{MsgID: int(svc.ID)}, Limit: 10,
	})
	if err != nil {
		t.Fatalf("bob getGroupCall by invite message: %v", err)
	}
	if gc := bobGetOut.(*tg.PhoneGroupCall).Call.(*tg.GroupCall); gc.ID != call.ID {
		t.Fatalf("invite message resolved call id = %d, want %d", gc.ID, call.ID)
	}
	if _, err := joinConferenceForTest(t, env.d, env.calleeSess, &tg.InputGroupCallInviteMessage{MsgID: int(svc.ID)}, 9101, nil); err != nil {
		t.Fatalf("bob join by invite message: %v", err)
	}
	if _, err := replyRPCErr(t, env.d, env.callerSess, inviteReq); !isRPCError(err, 400, "USER_ALREADY_PARTICIPANT") {
		t.Fatalf("invite active participant err = %v, want USER_ALREADY_PARTICIPANT", err)
	}

	// Carol receives an invite, declines it, and loses access.
	carolReq := &tg.PhoneInviteConferenceCallParticipantRequest{
		Call: input, UserID: &tg.InputUser{UserID: carol.ID, AccessHash: carol.AccessHash},
	}
	carolOut, err := replyRPCErr(t, env.d, env.callerSess, carolReq)
	if err != nil {
		t.Fatalf("invite carol: %v", err)
	}
	carolMsg := findCallUpdateOrFail[*tg.UpdateNewMessage](t, carolOut.(*tg.Updates)).Message.(*tg.MessageService)
	declineOut, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneDeclineConferenceCallInviteRequest{MsgID: int(carolMsg.ID)})
	if err != nil {
		t.Fatalf("decline invite: %v", err)
	}
	if upd, ok := findCallUpdate[*tg.UpdateGroupCall](declineOut.(*tg.Updates)); !ok || upd.Call.(*tg.GroupCall).ID != call.ID {
		t.Fatalf("decline response update = %#v", declineOut)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneGetGroupCallRequest{Call: input, Limit: 10}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("declined invitee getGroupCall err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneDeclineConferenceCallInviteRequest{MsgID: 999999}); !isRPCError(err, 400, "MESSAGE_ID_INVALID") {
		t.Fatalf("decline bogus msg err = %v, want MESSAGE_ID_INVALID", err)
	}
	// Slug grants access by link (carol can join via slug).
	if _, err := joinConferenceForTest(t, env.d, env.otherSess, &tg.InputGroupCallSlug{Slug: slug}, 9102, nil); err != nil {
		t.Fatalf("carol join by slug: %v", err)
	}
}

func TestConferenceChainBlocksBroadcastAndRemoval(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	alice, bob, carol := env.caller, env.callee, env.other
	call, _ := createConferenceForTest(t, env.d, env.callerSess, 78, false)
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	slugRef := &tg.InputGroupCallSlug{Slug: conferenceSlugFromLink(t, call.InviteLink)}

	// Join blocks seed sub-chain 0; server rewrites the constructor.
	aliceBlock := conferenceTestBlock(conferenceChainBlockConstructor, "alice-join")
	aliceJoin, err := joinConferenceForTest(t, env.d, env.callerSess, input, 9001, aliceBlock)
	if err != nil {
		t.Fatalf("alice join: %v", err)
	}
	chain, ok := findCallUpdate[*tg.UpdateGroupCallChainBlocks](aliceJoin)
	if !ok || chain.SubChainID != 0 || chain.NextOffset != 1 || len(chain.Blocks) != 1 || conferenceTestConstructor(chain.Blocks[0]) != conferenceChainBlockServerConstructor {
		t.Fatalf("alice join chain update = %#v", chain)
	}

	// Duplicate join block is rejected and leaves bob inactive.
	if _, err := joinConferenceForTest(t, env.d, env.calleeSess, slugRef, 9002, append([]byte(nil), aliceBlock...)); !isRPCError(err, 400, "CONF_WRITE_CHAIN_INVALID") {
		t.Fatalf("duplicate join block err = %v, want CONF_WRITE_CHAIN_INVALID", err)
	}
	gpOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupParticipantsRequest{Call: input})
	if err != nil {
		t.Fatalf("getGroupParticipants after duplicate join: %v", err)
	}
	if gp := gpOut.(*tg.PhoneGroupParticipants); gp.Count != 1 {
		t.Fatalf("participants after duplicate join = %d, want 1", gp.Count)
	}

	// Bob joins via slug with a fresh block.
	bobBlock := conferenceTestBlock(conferenceChainBlockConstructor, "bob-join")
	bobJoin, err := joinConferenceForTest(t, env.d, env.calleeSess, slugRef, 9003, bobBlock)
	if err != nil {
		t.Fatalf("bob join: %v", err)
	}
	if chain := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, bobJoin); chain.NextOffset != 2 || len(chain.Blocks) != 1 {
		t.Fatalf("bob join chain update = %+v", chain)
	}

	// Broadcast sub-chain 1 (active participant only).
	commitBlock := conferenceTestBlock(conferenceBroadcastCommitConstructor, "commit-1")
	bOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneSendConferenceCallBroadcastRequest{Call: input, Block: commitBlock})
	if err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	bc := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, bOut.(*tg.Updates))
	if bc.SubChainID != 1 || bc.NextOffset != 1 || conferenceTestConstructor(bc.Blocks[0]) != conferenceBroadcastCommitServerConstructor {
		t.Fatalf("broadcast chain update = %+v", bc)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneSendConferenceCallBroadcastRequest{Call: input, Block: commitBlock}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider broadcast err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneSendConferenceCallBroadcastRequest{Call: slugRef, Block: commitBlock}); !isRPCError(err, 400, "GROUPCALL_JOIN_MISSING") {
		t.Fatalf("non-participant slug broadcast err = %v, want GROUPCALL_JOIN_MISSING", err)
	}
	revealBlock := conferenceTestBlock(conferenceBroadcastRevealConstructor, "reveal-2")
	if _, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneSendConferenceCallBroadcastRequest{Call: input, Block: revealBlock}); err != nil {
		t.Fatalf("bob broadcast: %v", err)
	}
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneSendConferenceCallBroadcastRequest{Call: input, Block: commitBlock}); !isRPCError(err, 400, "CONF_WRITE_CHAIN_INVALID") {
		t.Fatalf("duplicate broadcast err = %v, want CONF_WRITE_CHAIN_INVALID", err)
	}
	latestOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneGetGroupCallChainBlocksRequest{
		Call: input, SubChainID: 1, Offset: database.GroupCallChainBlockLatestOffset, Limit: 1,
	})
	if err != nil {
		t.Fatalf("get latest chain block: %v", err)
	}
	latest := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, latestOut.(*tg.Updates))
	if latest.NextOffset != 2 || len(latest.Blocks) != 1 || conferenceTestConstructor(latest.Blocks[0]) != conferenceBroadcastRevealServerConstructor {
		t.Fatalf("latest broadcast block = %+v", latest)
	}

	// Carol joins via slug and leaves; bob removes her left row with a chain block.
	carolBlock := conferenceTestBlock(conferenceChainBlockConstructor, "carol-join")
	if _, err := joinConferenceForTest(t, env.d, env.otherSess, slugRef, 9004, carolBlock); err != nil {
		t.Fatalf("carol join: %v", err)
	}
	if _, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneLeaveGroupCallRequest{Call: input}); err != nil {
		t.Fatalf("carol leave: %v", err)
	}
	removeLeftBlock := conferenceTestBlock(conferenceChainBlockConstructor, "remove-left-carol")
	leftOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneDeleteConferenceCallParticipantsRequest{
		Call: input, IDs: []int64{carol.ID}, OnlyLeft: true, Block: removeLeftBlock,
	})
	if err != nil {
		t.Fatalf("only_left remove: %v", err)
	}
	if chain := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, leftOut.(*tg.Updates)); chain.NextOffset != 4 || len(chain.Blocks) != 1 {
		t.Fatalf("only_left chain update = %+v", chain)
	}
	// Duplicate only_left with a new block must not append a stale block.
	staleOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneDeleteConferenceCallParticipantsRequest{
		Call: input, IDs: []int64{carol.ID}, OnlyLeft: true,
		Block: conferenceTestBlock(conferenceChainBlockConstructor, "stale-remove-left-carol"),
	})
	if err != nil {
		t.Fatalf("duplicate only_left remove: %v", err)
	}
	if chain, ok := findCallUpdate[*tg.UpdateGroupCallChainBlocks](staleOut.(*tg.Updates)); ok {
		t.Fatalf("duplicate only_left appended chain block: %+v", chain)
	}
	// Non-creator cannot kick another participant.
	if _, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneDeleteConferenceCallParticipantsRequest{
		Call: input, IDs: []int64{alice.ID}, Kick: true,
		Block: conferenceTestBlock(conferenceChainBlockConstructor, "bob-kick-alice"),
	}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("forbidden kick err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	// OnlyLeft + Kick together is invalid.
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneDeleteConferenceCallParticipantsRequest{
		Call: input, IDs: []int64{bob.ID}, OnlyLeft: true, Kick: true,
	}); !isRPCError(err, 400, "BAD_REQUEST") {
		t.Fatalf("only_left+kick err = %v, want BAD_REQUEST", err)
	}
	// Creator kicks bob with a chain block.
	kickBlock := conferenceTestBlock(conferenceChainBlockConstructor, "kick-bob")
	kickOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneDeleteConferenceCallParticipantsRequest{
		Call: input, IDs: []int64{bob.ID}, Kick: true, Block: kickBlock,
	})
	if err != nil {
		t.Fatalf("kick bob: %v", err)
	}
	kickUpdates := kickOut.(*tg.Updates)
	if chain := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, kickUpdates); chain.NextOffset != 5 || len(chain.Blocks) != 1 {
		t.Fatalf("kick chain update = %+v", chain)
	}
	parts := findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, kickUpdates)
	if len(parts.Participants) != 1 || !parts.Participants[0].Left || parts.Participants[0].Peer.(*tg.PeerUser).UserID != bob.ID {
		t.Fatalf("kick participants update = %+v", parts.Participants)
	}

	// Non-creator cannot discard; last active participant leave discards.
	if _, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneDiscardGroupCallRequest{Call: input}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("kicked participant discard err = %v, want GROUPCALL_FORBIDDEN", err)
	}
	// Re-join bob via slug so he can test discard permission as a participant.
	if _, err := joinConferenceForTest(t, env.d, env.calleeSess, slugRef, 9005, conferenceTestBlock(conferenceChainBlockConstructor, "bob-rejoin")); err != nil {
		t.Fatalf("bob rejoin: %v", err)
	}
	if _, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneDiscardGroupCallRequest{Call: input}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("participant discard err = %v, want CHAT_ADMIN_REQUIRED", err)
	}
	if _, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneLeaveGroupCallRequest{Call: input}); err != nil {
		t.Fatalf("bob leave: %v", err)
	}
	aliceLeaveOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneLeaveGroupCallRequest{Call: input})
	if err != nil {
		t.Fatalf("alice last leave: %v", err)
	}
	discardUpd := findCallUpdateOrFail[*tg.UpdateGroupCall](t, aliceLeaveOut.(*tg.Updates))
	if _, ok := discardUpd.Call.(*tg.GroupCallDiscarded); !ok {
		t.Fatalf("last leave update = %T, want GroupCallDiscarded", discardUpd.Call)
	}
	if _, err := joinConferenceForTest(t, env.d, env.calleeSess, input, 9006, nil); !isRPCError(err, 400, "GROUPCALL_ALREADY_DISCARDED") {
		t.Fatalf("join after last leave err = %v, want GROUPCALL_ALREADY_DISCARDED", err)
	}
	// Historical participant cleanup RPCs still work after discard.
	bobGetOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneGetGroupCallRequest{Call: input, Limit: 10})
	if err != nil {
		t.Fatalf("bob getGroupCall after discard: %v", err)
	}
	if _, ok := bobGetOut.(*tg.PhoneGroupCall).Call.(*tg.GroupCallDiscarded); !ok {
		t.Fatalf("bob call after discard = %T", bobGetOut.(*tg.PhoneGroupCall).Call)
	}
	checkOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9005}})
	if err != nil || len(checkOut.(groupCallSourceVector)) != 0 {
		t.Fatalf("check after discard = %v err=%v, want empty", checkOut, err)
	}
	chainOut, err := replyRPCErr(t, env.d, env.calleeSess, &tg.PhoneGetGroupCallChainBlocksRequest{Call: input, SubChainID: 0, Offset: 0, Limit: 20})
	if err != nil {
		t.Fatalf("get chain blocks after discard: %v", err)
	}
	gotChain := findCallUpdateOrFail[*tg.UpdateGroupCallChainBlocks](t, chainOut.(*tg.Updates))
	if len(gotChain.Blocks) != 6 || gotChain.NextOffset != 6 {
		t.Fatalf("chain after discard blocks=%d next=%d, want 6/6", len(gotChain.Blocks), gotChain.NextOffset)
	}
}

func TestPhoneDiscardMigrateConferenceCarriesSlug(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	peer, _ := establishPhoneCall(t, env, 42)
	call, _ := createConferenceForTest(t, env.d, env.callerSess, 99, false)
	slug := conferenceSlugFromLink(t, call.InviteLink)

	// Unknown/empty slug is rejected.
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 1, Reason: &tg.PhoneCallDiscardReasonMigrateConferenceCall{Slug: "does-not-exist"},
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("unknown slug discard err = %v, want GROUPCALL_INVALID", err)
	}
	if _, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 1, Reason: &tg.PhoneCallDiscardReasonMigrateConferenceCall{},
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("empty slug discard err = %v, want GROUPCALL_INVALID", err)
	}

	out, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 1, Reason: &tg.PhoneCallDiscardReasonMigrateConferenceCall{Slug: slug},
	})
	if err != nil {
		t.Fatalf("discard migrate conference: %v", err)
	}
	upd, ok := findCallUpdate[*tg.UpdatePhoneCall](out.(*tg.Updates))
	if !ok {
		t.Fatalf("discard response missing UpdatePhoneCall: %#v", out.(*tg.Updates).Updates)
	}
	discarded, ok := upd.PhoneCall.(*tg.PhoneCallDiscarded)
	if !ok {
		t.Fatalf("discard phone call = %T", upd.PhoneCall)
	}
	reason, ok := discarded.Reason.(*tg.PhoneCallDiscardReasonMigrateConferenceCall)
	if !ok || reason.Slug != slug {
		t.Fatalf("discard reason = %#v, want migrate slug %q", discarded.Reason, slug)
	}
	// Migrating a call into a conference must not record phone-call history.
	ctx := context.Background()
	var n int
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND service_action=?`,
		env.caller.ID, env.callee.ID, database.ServiceActionPhoneCall).Scan(&n); err != nil {
		t.Fatalf("count call history: %v", err)
	}
	if n != 0 {
		t.Fatalf("migrate_conference recorded %d call history messages, want 0", n)
	}
}

var _ layerx.Out = (*tg.Updates)(nil)
