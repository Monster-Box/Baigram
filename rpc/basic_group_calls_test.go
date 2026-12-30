package rpc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/livestream"
	"github.com/Monster-Box/Baigram/mtp"
)

func groupCallTestJoinParams(t *testing.T, ssrc int) tg.DataJSON {
	t.Helper()
	payload := map[string]any{
		"ssrc":  int32(uint32(ssrc)),
		"ufrag": "ufragtest",
		"pwd":   "pwdtest123456789012345678",
		"fingerprints": []map[string]any{{
			"hash":        "sha-256",
			"fingerprint": "AA:BB:CC:DD",
			"setup":       "passive",
		}},
		"ssrc-groups": []map[string]any{{
			"semantics": "SIM",
			"sources":   []int64{int64(int32(uint32(ssrc + 10)))},
		}},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal join params: %v", err)
	}
	return tg.DataJSON{Data: string(raw)}
}

func findCallUpdate[T any](updates *tg.Updates) (T, bool) {
	var zero T
	if updates == nil {
		return zero, false
	}
	for _, u := range updates.Updates {
		if v, ok := u.(T); ok {
			return v, true
		}
	}
	return zero, false
}

func cleanupGroupCallFixture(t *testing.T, st *database.Store, chatID int64) {
	t.Helper()
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE p FROM group_call_participants p JOIN group_calls c ON c.call_id=p.call_id WHERE c.chat_id=?`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE o FROM group_call_participant_overrides o JOIN group_calls c ON c.call_id=o.call_id WHERE c.chat_id=?`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE s FROM group_call_schedule_subscribers s JOIN group_calls c ON c.call_id=s.call_id WHERE c.chat_id=?`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM group_call_messages WHERE call_id IN (SELECT call_id FROM group_calls WHERE chat_id=?)`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM group_calls WHERE chat_id=?`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM group_call_rtmp_keys WHERE chat_id=?`, chatID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM group_call_default_join_as WHERE chat_id=?`, chatID)
	})
}

func createBasicGroupCall(t *testing.T, f *basicGroupFixture, actor *database.User, req *tg.PhoneCreateGroupCallRequest) (*tg.GroupCall, *tg.Updates) {
	t.Helper()
	out, err := replyRPCErr(t, f.d, testSession(actor.ID), req)
	if err != nil {
		t.Fatalf("createGroupCall: %v", err)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("createGroupCall result = %T", out)
	}
	upd, ok := findCallUpdate[*tg.UpdateGroupCall](updates)
	if !ok {
		t.Fatalf("createGroupCall missing UpdateGroupCall: %#v", updates.Updates)
	}
	call, ok := upd.Call.(*tg.GroupCall)
	if !ok {
		t.Fatalf("createGroupCall call = %T", upd.Call)
	}
	return call, updates
}

func joinBasicGroupCall(t *testing.T, f *basicGroupFixture, actor *database.User, call *tg.GroupCall, ssrc int) *tg.Updates {
	t.Helper()
	out, err := replyRPCErr(t, f.d, testSession(actor.ID), &tg.PhoneJoinGroupCallRequest{
		Call:   &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
		JoinAs: &tg.InputPeerSelf{},
		Params: groupCallTestJoinParams(t, ssrc),
	})
	if err != nil {
		t.Fatalf("joinGroupCall: %v", err)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("joinGroupCall result = %T", out)
	}
	return updates
}

func TestBasicGroupCallLifecycle(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	ctx := context.Background()

	call, createUpdates := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: 1,
	})
	if !call.Creator || !call.CanChangeJoinMuted || call.JoinMuted || call.Version != 1 || call.ParticipantsCount != 0 {
		t.Fatalf("created call = %+v", call)
	}
	if title, ok := call.GetTitle(); !ok || title != "group ops" {
		t.Fatalf("created call title = %q ok=%v", title, ok)
	}
	if call.UnmutedVideoLimit != groupCallUnmutedVideoLimit {
		t.Fatalf("unmuted_video_limit = %d", call.UnmutedVideoLimit)
	}
	msgUpd, ok := findCallUpdate[*tg.UpdateNewMessage](createUpdates)
	if !ok {
		t.Fatalf("create response missing service message")
	}
	svc, ok := msgUpd.Message.(*tg.MessageService)
	if !ok {
		t.Fatalf("create message = %T, want MessageService", msgUpd.Message)
	}
	if _, ok := svc.Action.(*tg.MessageActionGroupCall); !ok {
		t.Fatalf("create service action = %T", svc.Action)
	}

	// Chat flags and ChatFull.call are populated for members.
	fullOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat: %v", err)
	}
	full := fullOut.(*tg.MessagesChatFull)
	chat := full.Chats[0].(*tg.Chat)
	if !chat.CallActive || chat.CallNotEmpty {
		t.Fatalf("chat call flags active=%v notEmpty=%v, want true/false", chat.CallActive, chat.CallNotEmpty)
	}
	input, ok := full.FullChat.(*tg.ChatFull).GetCall()
	if !ok {
		t.Fatal("ChatFull.call missing")
	}
	ig, ok := input.(*tg.InputGroupCall)
	if !ok || ig.ID != call.ID || ig.AccessHash != call.AccessHash {
		t.Fatalf("ChatFull.call = %#v", input)
	}

	// Already started.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 2}); !isRPCError(err, 400, "GROUPCALL_ALREADY_STARTED") {
		t.Fatalf("second create err = %v, want GROUPCALL_ALREADY_STARTED", err)
	}

	// Join.
	joinUpdates := joinBasicGroupCall(t, f, f.bob, call, 9001)
	conn, ok := findCallUpdate[*tg.UpdateGroupCallConnection](joinUpdates)
	if !ok {
		t.Fatal("join response missing UpdateGroupCallConnection")
	}
	var connParams struct {
		Transport struct {
			Ufrag        string `json:"ufrag"`
			Pwd          string `json:"pwd"`
			Fingerprints []struct {
				Hash        string `json:"hash"`
				Fingerprint string `json:"fingerprint"`
				Setup       string `json:"setup"`
			} `json:"fingerprints"`
		} `json:"transport"`
		Video struct {
			Endpoint string `json:"endpoint"`
		} `json:"video"`
	}
	if err := json.Unmarshal([]byte(conn.Params.Data), &connParams); err != nil {
		t.Fatalf("parse connection params: %v", err)
	}
	if connParams.Transport.Ufrag == "" || connParams.Transport.Pwd == "" || len(connParams.Transport.Fingerprints) != 1 || connParams.Transport.Fingerprints[0].Setup != "active" {
		t.Fatalf("connection params transport = %+v", connParams.Transport)
	}
	if connParams.Video.Endpoint != "audio-9001" {
		t.Fatalf("video endpoint = %q", connParams.Video.Endpoint)
	}
	partUpd, ok := findCallUpdate[*tg.UpdateGroupCallParticipants](joinUpdates)
	if !ok || len(partUpd.Participants) != 1 {
		t.Fatalf("join participants update = %#v", partUpd)
	}
	row := partUpd.Participants[0]
	if !row.Self || !row.VideoJoined || row.Source != 9001 || row.Left {
		t.Fatalf("join self row = %+v", row)
	}
	callUpd, ok := findCallUpdate[*tg.UpdateGroupCall](joinUpdates)
	if !ok {
		t.Fatal("join response missing UpdateGroupCall")
	}
	jc := callUpd.Call.(*tg.GroupCall)
	if jc.Version != 2 || jc.ParticipantsCount != 1 {
		t.Fatalf("join call version=%d count=%d, want 2/1", jc.Version, jc.ParticipantsCount)
	}

	// checkGroupCall returns the subset of own sources (wire format vector<int>).
	out, wire := callRPCAsWire(t, f.d, testSession(f.bob.ID), &tg.PhoneCheckGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, Sources: []int{9001, 1234},
	})
	vec, ok := out.(groupCallSourceVector)
	if !ok {
		t.Fatalf("checkGroupCall result = %T", out)
	}
	if len(vec) != 1 || vec[0] != 9001 {
		t.Fatalf("checkGroupCall = %v, want [9001]", vec)
	}
	if len(wire) != 12 || binary.LittleEndian.Uint32(wire[:4]) != 0x1cb5c415 ||
		binary.LittleEndian.Uint32(wire[4:8]) != 1 || int(int32(binary.LittleEndian.Uint32(wire[8:12]))) != 9001 {
		t.Fatalf("checkGroupCall wire = %x", wire)
	}

	// getGroupParticipants.
	gpOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneGetGroupParticipantsRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
	})
	if err != nil {
		t.Fatalf("getGroupParticipants: %v", err)
	}
	gp := gpOut.(*tg.PhoneGroupParticipants)
	if gp.Count != 1 || gp.Version != 2 || len(gp.Participants) != 1 || gp.Participants[0].Source != 9001 {
		t.Fatalf("getGroupParticipants = %+v", gp)
	}

	// Duplicate SSRC from another participant.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneJoinGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, JoinAs: &tg.InputPeerSelf{},
		Params: groupCallTestJoinParams(t, 9001),
	}); !isRPCError(err, 400, "GROUPCALL_SSRC_DUPLICATE_MUCH") {
		t.Fatalf("duplicate ssrc err = %v, want GROUPCALL_SSRC_DUPLICATE_MUCH", err)
	}

	// Alice joins with a different ssrc.
	aliceJoin := joinBasicGroupCall(t, f, f.alice, call, 9002)
	if upd, _ := findCallUpdate[*tg.UpdateGroupCall](aliceJoin); upd == nil || upd.Call.(*tg.GroupCall).Version != 3 {
		t.Fatalf("alice join call version update missing/wrong")
	}

	// Self mute.
	muteReq := &tg.PhoneEditGroupCallParticipantRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, Participant: &tg.InputPeerSelf{},
	}
	muteReq.SetMuted(true)
	muteOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), muteReq)
	if err != nil {
		t.Fatalf("self mute: %v", err)
	}
	muteUpd, _ := findCallUpdate[*tg.UpdateGroupCallParticipants](muteOut.(*tg.Updates))
	if muteUpd == nil || !muteUpd.Participants[0].Muted || muteUpd.Version != 4 {
		t.Fatalf("self mute update = %#v", muteUpd)
	}

	// Leave.
	leaveOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneLeaveGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
	})
	if err != nil {
		t.Fatalf("leaveGroupCall: %v", err)
	}
	leaveUpd, _ := findCallUpdate[*tg.UpdateGroupCallParticipants](leaveOut.(*tg.Updates))
	if leaveUpd == nil || !leaveUpd.Participants[0].Left || leaveUpd.Version != 5 {
		t.Fatalf("leave update = %#v", leaveUpd)
	}
	if ssrcs, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneCheckGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, Sources: []int{9001},
	}); err != nil || len(ssrcs.(groupCallSourceVector)) != 0 {
		t.Fatalf("check after leave = %v err=%v", ssrcs, err)
	}

	// Non-admin cannot discard; non-member cannot touch the call at all.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneDiscardGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
	}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member discard err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, Limit: 10,
	}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider getGroupCall err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash + 1}, Limit: 10,
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("bad access hash err = %v", err)
	}

	// Discard.
	discardOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneDiscardGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
	})
	if err != nil {
		t.Fatalf("discardGroupCall: %v", err)
	}
	discardUpd, _ := findCallUpdate[*tg.UpdateGroupCall](discardOut.(*tg.Updates))
	if discardUpd == nil {
		t.Fatal("discard response missing UpdateGroupCall")
	}
	if _, ok := discardUpd.Call.(*tg.GroupCallDiscarded); !ok {
		t.Fatalf("discard call = %T, want GroupCallDiscarded", discardUpd.Call)
	}
	if _, ok := findCallUpdate[*tg.UpdateNewMessage](discardOut.(*tg.Updates)); !ok {
		t.Fatal("discard response missing ended service message")
	}
	fullOut, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetFullChatRequest{ChatID: f.chatID})
	if err != nil {
		t.Fatalf("getFullChat after discard: %v", err)
	}
	chat = fullOut.(*tg.MessagesChatFull).Chats[0].(*tg.Chat)
	if chat.CallActive {
		t.Fatal("chat still call_active after discard")
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneJoinGroupCallRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, JoinAs: &tg.InputPeerSelf{},
		Params: groupCallTestJoinParams(t, 9100),
	}); !isRPCError(err, 400, "GROUPCALL_ALREADY_DISCARDED") {
		t.Fatalf("join discarded err = %v", err)
	}
	_ = ctx
}

func isRPCError(err error, code int, msg string) bool {
	if err == nil {
		return false
	}
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) {
		return false
	}
	return int(rpcErr.Code) == code && rpcErr.Message == msg
}

func callRawRPCErr(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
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

func TestBasicGroupCallAuthorization(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)

	// Non-member cannot create.
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1}); !isRPCError(err, 400, "PEER_ID_INVALID") {
		t.Fatalf("outsider create err = %v", err)
	}
	// Regular member cannot create.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 2}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member create err = %v", err)
	}
	// Bad peer type.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCreateGroupCallRequest{Peer: &tg.InputPeerUser{UserID: f.bob.ID}, RandomID: 3}); !isRPCError(err, 400, "PEER_ID_INVALID") {
		t.Fatalf("user peer create err = %v", err)
	}
	// Too-long title is rejected; an empty title falls back to the group title.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 4, Title: strings.Repeat("x", maxGroupCallTitleLength+1)}); !isRPCError(err, 400, "TITLE_INVALID") {
		t.Fatalf("long title create err = %v", err)
	}
	blank, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 6, Title: "   "})
	if title, ok := blank.GetTitle(); !ok || title != "group ops" {
		t.Fatalf("blank title fallback = %q ok=%v", title, ok)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneDiscardGroupCallRequest{
		Call: &tg.InputGroupCall{ID: blank.ID, AccessHash: blank.AccessHash},
	}); err != nil {
		t.Fatalf("discard blank call: %v", err)
	}
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 5})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// Outsider cannot join or read participants.
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.PhoneJoinGroupCallRequest{
		Call: input, JoinAs: &tg.InputPeerSelf{}, Params: groupCallTestJoinParams(t, 8001),
	}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider join err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.PhoneGetGroupParticipantsRequest{Call: input}); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider participants err = %v", err)
	}
	// Invalid call class.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallRequest{
		Call: &tg.InputGroupCallSlug{Slug: "abc"}, Limit: 10,
	}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("slug call err = %v", err)
	}
	// Non-admin cannot edit title/settings/record/invite to outsiders.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneEditGroupCallTitleRequest{Call: input, Title: "x"}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member edit title err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneToggleGroupCallSettingsRequest{Call: input}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member toggle settings err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneToggleGroupCallRecordRequest{Call: input, Start: true}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member toggle record err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneInviteToGroupCallRequest{
		Call: input, Users: []tg.InputUserClass{&tg.InputUser{UserID: f.carol.ID, AccessHash: f.carol.AccessHash}},
	}); !isRPCError(err, 400, "USER_NOT_PARTICIPANT") {
		t.Fatalf("invite outsider err = %v", err)
	}
	// A member who has not joined cannot edit a participant.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneEditGroupCallParticipantRequest{
		Call: input, Participant: &tg.InputPeerSelf{},
	}); !isRPCError(err, 400, "GROUPCALL_JOIN_MISSING") {
		t.Fatalf("edit not joined err = %v", err)
	}
}

func TestBasicGroupCallEditPermissions(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	joinBasicGroupCall(t, f, f.alice, call, 9001)
	joinBasicGroupCall(t, f, f.bob, call, 9002)

	// Bob raises hand.
	raise := &tg.PhoneEditGroupCallParticipantRequest{Call: input, Participant: &tg.InputPeerSelf{}}
	raise.SetRaiseHand(true)
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), raise)
	if err != nil {
		t.Fatalf("raise hand: %v", err)
	}
	row := findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, out.(*tg.Updates)).Participants[0]
	rating, ok := row.GetRaiseHandRating()
	if !ok || rating <= 0 {
		t.Fatalf("raise hand row = %+v", row)
	}

	// Admin mutes bob.
	mute := &tg.PhoneEditGroupCallParticipantRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	}
	mute.SetMuted(true)
	out, err = replyRPCErr(t, f.d, testSession(f.alice.ID), mute)
	if err != nil {
		t.Fatalf("admin mute: %v", err)
	}
	row = findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, out.(*tg.Updates)).Participants[0]
	if !row.Muted || row.CanSelfUnmute {
		t.Fatalf("admin-muted row = %+v", row)
	}

	// Bob cannot unmute himself.
	selfUnmute := &tg.PhoneEditGroupCallParticipantRequest{Call: input, Participant: &tg.InputPeerSelf{}}
	selfUnmute.SetMuted(false)
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), selfUnmute); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("self unmute err = %v", err)
	}

	// Admin unmutes bob: muted cleared, can_self_unmute restored, raised hand cleared.
	allow := &tg.PhoneEditGroupCallParticipantRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	}
	allow.SetMuted(false)
	out, err = replyRPCErr(t, f.d, testSession(f.alice.ID), allow)
	if err != nil {
		t.Fatalf("admin allow: %v", err)
	}
	row = findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, out.(*tg.Updates)).Participants[0]
	if row.Muted || !row.CanSelfUnmute {
		t.Fatalf("allow row = %+v", row)
	}
	if _, ok := row.GetRaiseHandRating(); ok {
		t.Fatalf("allow must clear raised hand: %+v", row)
	}
	selfMute := &tg.PhoneEditGroupCallParticipantRequest{Call: input, Participant: &tg.InputPeerSelf{}}
	selfMute.SetMuted(true)
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), selfMute); err != nil {
		t.Fatalf("self mute after allow: %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), selfUnmute); err != nil {
		t.Fatalf("self unmute after allow: %v", err)
	}

	// Admin volume.
	vol := &tg.PhoneEditGroupCallParticipantRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	}
	vol.SetVolume(5000)
	out, err = replyRPCErr(t, f.d, testSession(f.alice.ID), vol)
	if err != nil {
		t.Fatalf("admin volume: %v", err)
	}
	row = findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, out.(*tg.Updates)).Participants[0]
	if v, ok := row.GetVolume(); !ok || v != 5000 || !row.VolumeByAdmin {
		t.Fatalf("volume row = %+v", row)
	}
	vol.SetVolume(30000)
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), vol); !isRPCError(err, 400, "USER_VOLUME_INVALID") {
		t.Fatalf("invalid volume err = %v", err)
	}

	// Member local mute override: per-viewer, no version bump, pushed only to setter.
	var pushedTo []int64
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushedTo = append(pushedTo, userID)
		return 1
	})
	before, _, _ := f.st.GetGroupCall(context.Background(), call.ID)
	localMute := &tg.PhoneEditGroupCallParticipantRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.alice.ID, AccessHash: f.alice.AccessHash},
	}
	localMute.SetMuted(true)
	out, err = replyRPCErr(t, f.d, testSession(f.bob.ID), localMute)
	if err != nil {
		t.Fatalf("member local mute: %v", err)
	}
	row = findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, out.(*tg.Updates)).Participants[0]
	if !row.Min || !row.MutedByYou {
		t.Fatalf("override row = %+v", row)
	}
	after, _, _ := f.st.GetGroupCall(context.Background(), call.ID)
	if after.Version != before.Version {
		t.Fatalf("override bumped version: %d -> %d", before.Version, after.Version)
	}
	if p, found, _ := f.st.GetGroupCallParticipant(context.Background(), call.ID, f.alice.ID); !found || p.Muted {
		t.Fatalf("target authoritative state polluted: %+v", p)
	}
	for _, uid := range pushedTo {
		if uid != f.bob.ID {
			t.Fatalf("override pushed to %d, want setter only", uid)
		}
	}
	f.d.SetPusher(nil)

	// Title edit.
	titleOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneEditGroupCallTitleRequest{Call: input, Title: "new title"})
	if err != nil {
		t.Fatalf("edit title: %v", err)
	}
	tc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, titleOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if title, ok := tc.GetTitle(); !ok || title != "new title" {
		t.Fatalf("title = %q ok=%v", title, ok)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneEditGroupCallTitleRequest{Call: input, Title: "   "}); !isRPCError(err, 400, "TITLE_INVALID") {
		t.Fatalf("empty title err = %v", err)
	}

	// Toggle settings join_muted.
	settings := &tg.PhoneToggleGroupCallSettingsRequest{Call: input}
	settings.SetJoinMuted(true)
	sOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), settings)
	if err != nil {
		t.Fatalf("toggle settings: %v", err)
	}
	sc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, sOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if !sc.JoinMuted {
		t.Fatalf("join_muted not set: %+v", sc)
	}

	// Record.
	recOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneToggleGroupCallRecordRequest{Call: input, Start: true, Video: true})
	if err != nil {
		t.Fatalf("toggle record: %v", err)
	}
	rc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, recOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if !rc.RecordVideoActive || rc.RecordStartDate <= 0 {
		t.Fatalf("record call = %+v", rc)
	}

	// Invite service message.
	invOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneInviteToGroupCallRequest{
		Call: input, Users: []tg.InputUserClass{&tg.InputUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash}},
	})
	if err != nil {
		t.Fatalf("invite: %v", err)
	}
	invMsg := findCallUpdateOrFail[*tg.UpdateNewMessage](t, invOut.(*tg.Updates)).Message.(*tg.MessageService)
	invAction, ok := invMsg.Action.(*tg.MessageActionInviteToGroupCall)
	if !ok || len(invAction.Users) != 1 || invAction.Users[0] != f.bob.ID {
		t.Fatalf("invite action = %#v", invMsg.Action)
	}

	// Join-as choices and defaults.
	joinAsOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneGetGroupCallJoinAsRequest{Peer: f.peer()})
	if err != nil {
		t.Fatalf("getGroupCallJoinAs: %v", err)
	}
	if peers := joinAsOut.(*tg.PhoneJoinAsPeers).Peers; len(peers) != 2 {
		t.Fatalf("admin joinAs peers = %#v", peers)
	}
	bobJoinAs, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallJoinAsRequest{Peer: f.peer()})
	if err != nil {
		t.Fatalf("getGroupCallJoinAs bob: %v", err)
	}
	if peers := bobJoinAs.(*tg.PhoneJoinAsPeers).Peers; len(peers) != 1 {
		t.Fatalf("member joinAs peers = %#v", peers)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSaveDefaultGroupCallJoinAsRequest{
		Peer: f.peer(), JoinAs: &tg.InputPeerChat{ChatID: f.chatID},
	}); !isRPCError(err, 400, "JOIN_AS_PEER_INVALID") {
		t.Fatalf("member save chat joinAs err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneSaveDefaultGroupCallJoinAsRequest{
		Peer: f.peer(), JoinAs: &tg.InputPeerChat{ChatID: f.chatID},
	}); err != nil {
		t.Fatalf("admin save chat joinAs: %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSaveDefaultSendAsRequest{
		Call: input, SendAs: &tg.InputPeerUser{UserID: f.alice.ID},
	}); !isRPCError(err, 400, "SEND_AS_PEER_INVALID") {
		t.Fatalf("saveDefaultSendAs other err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSaveDefaultSendAsRequest{
		Call: input, SendAs: &tg.InputPeerSelf{},
	}); err != nil {
		t.Fatalf("saveDefaultSendAs self: %v", err)
	}
	starsOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallStarsRequest{Call: input})
	if err != nil {
		t.Fatalf("getGroupCallStars: %v", err)
	}
	if stars := starsOut.(*tg.PhoneGroupCallStars); len(stars.TopDonors) != 0 || stars.TotalStars != 0 {
		t.Fatalf("stars = %+v", stars)
	}
	exportOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneExportGroupCallInviteRequest{Call: input})
	if err != nil {
		t.Fatalf("export invite err = %v", err)
	}
	exported := exportOut.(*tg.PhoneExportedGroupCallInvite)
	inv, err := f.st.GetBasicGroupDefaultInvite(context.Background(), f.groupID)
	if err != nil || inv == nil {
		t.Fatalf("default invite = %+v err=%v", inv, err)
	}
	if exported.Link != inviteLink(inv.Key) {
		t.Fatalf("export invite link = %q, want %q", exported.Link, inviteLink(inv.Key))
	}
}

func findCallUpdateOrFail[T any](t *testing.T, updates *tg.Updates) T {
	t.Helper()
	v, ok := findCallUpdate[T](updates)
	if !ok {
		var zero T
		t.Fatalf("missing update %T in %#v", zero, updates.Updates)
	}
	return v
}

func TestBasicGroupCallScheduled(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	now := time.Unix(1_700_000_000, 0)
	f.d.SetGroupCallClock(func() time.Time { return now })
	var pushed []*tg.Updates
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed = append(pushed, u)
		}
		return 1
	})

	// Past schedule date rejected.
	past := &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1}
	past.SetScheduleDate(int(now.Unix()) - 10)
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), past); !isRPCError(err, 400, "SCHEDULE_DATE_INVALID") {
		t.Fatalf("past schedule err = %v", err)
	}
	scheduleDate := int(now.Unix()) + 3600
	createReq := &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 2}
	createReq.SetScheduleDate(scheduleDate)
	call, createUpdates := createBasicGroupCall(t, f, f.alice, createReq)
	if got, ok := call.GetScheduleDate(); !ok || got != scheduleDate {
		t.Fatalf("schedule_date = %d ok=%v, want %d", got, ok, scheduleDate)
	}
	msgUpd := findCallUpdateOrFail[*tg.UpdateNewMessage](t, createUpdates)
	schedAction, ok := msgUpd.Message.(*tg.MessageService).Action.(*tg.MessageActionGroupCallScheduled)
	if !ok || schedAction.ScheduleDate != scheduleDate {
		t.Fatalf("scheduled service action = %#v", msgUpd.Message.(*tg.MessageService).Action)
	}
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// Bob subscribes to the start reminder.
	subOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneToggleGroupCallStartSubscriptionRequest{Call: input, Subscribed: true})
	if err != nil {
		t.Fatalf("toggle subscription: %v", err)
	}
	subCall := findCallUpdateOrFail[*tg.UpdateGroupCall](t, subOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if !subCall.ScheduleStartSubscribed {
		t.Fatal("subscription response missing schedule_start_subscribed")
	}
	getOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallRequest{Call: input, Limit: 10})
	if err != nil {
		t.Fatalf("bob getGroupCall: %v", err)
	}
	if !getOut.(*tg.PhoneGroupCall).Call.(*tg.GroupCall).ScheduleStartSubscribed {
		t.Fatal("bob getGroupCall missing subscribed flag")
	}
	getOut, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneGetGroupCallRequest{Call: input, Limit: 10})
	if err != nil {
		t.Fatalf("alice getGroupCall: %v", err)
	}
	if getOut.(*tg.PhoneGroupCall).Call.(*tg.GroupCall).ScheduleStartSubscribed {
		t.Fatal("alice unexpectedly subscribed")
	}

	// Non-admin cannot start.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneStartScheduledGroupCallRequest{Call: input}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member start scheduled err = %v", err)
	}

	// Start clears schedule_date and sends the started service message.
	pushed = nil
	startOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneStartScheduledGroupCallRequest{Call: input})
	if err != nil {
		t.Fatalf("startScheduledGroupCall: %v", err)
	}
	started := findCallUpdateOrFail[*tg.UpdateGroupCall](t, startOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if _, ok := started.GetScheduleDate(); ok {
		t.Fatal("started call still has schedule_date")
	}
	startMsg := findCallUpdateOrFail[*tg.UpdateNewMessage](t, startOut.(*tg.Updates))
	if _, ok := startMsg.Message.(*tg.MessageService).Action.(*tg.MessageActionGroupCall); !ok {
		t.Fatalf("start service action = %T", startMsg.Message.(*tg.MessageService).Action)
	}
	memberGotStart := false
	for _, upd := range pushed {
		for _, u := range upd.Updates {
			if gc, ok := u.(*tg.UpdateGroupCall); ok {
				if c, ok := gc.Call.(*tg.GroupCall); ok {
					if _, has := c.GetScheduleDate(); !has {
						memberGotStart = true
					}
				}
			}
		}
	}
	if !memberGotStart {
		t.Fatal("online members did not receive started updateGroupCall")
	}

	// Idempotent duplicate start.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneStartScheduledGroupCallRequest{Call: input}); err != nil {
		t.Fatalf("idempotent re-start: %v", err)
	}
	// Subscription no longer allowed after start.
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneToggleGroupCallStartSubscriptionRequest{Call: input, Subscribed: true}); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("subscription after start err = %v", err)
	}
	// Normal join works.
	joinBasicGroupCall(t, f, f.bob, call, 7001)
}

type fakeLiveStreams struct {
	channels map[int64][]livestream.LiveStreamChannel
	parts    map[int64]map[int64][]byte
	dropped  map[int64]bool
}

func newFakeLiveStreams() *fakeLiveStreams {
	return &fakeLiveStreams{
		channels: map[int64][]livestream.LiveStreamChannel{},
		parts:    map[int64]map[int64][]byte{},
		dropped:  map[int64]bool{},
	}
}

func (f *fakeLiveStreams) StreamChannels(chatID int64) []livestream.LiveStreamChannel {
	return f.channels[chatID]
}

func (f *fakeLiveStreams) StreamPart(chatID int64, timeMs int64, scale int) ([]byte, error) {
	if scale != 0 {
		return nil, livestream.ErrLiveStreamPartExpired
	}
	byTime, ok := f.parts[chatID]
	if !ok {
		return nil, livestream.ErrLiveStreamNoStream
	}
	part, ok := byTime[timeMs]
	if !ok {
		return nil, livestream.ErrLiveStreamPartNotReady
	}
	return part, nil
}

func (f *fakeLiveStreams) DropChannel(chatID int64) { f.dropped[chatID] = true }

func TestBasicGroupCallRTMP(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	live := newFakeLiveStreams()
	f.d.SetLiveStreams(live)
	f.d.SetGroupCallConfig(200, "rtmp://203.0.113.7:2400/live", 0)

	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1, RtmpStream: true})
	if !call.RtmpStream || !call.JoinMuted {
		t.Fatalf("rtmp call = %+v", call)
	}
	if _, ok := call.GetStreamDCID(); !ok {
		t.Fatal("rtmp call missing stream_dc_id")
	}
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// Admin gets url/key; revoke rotates the key and drops the live stream.
	urlOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneGetGroupCallStreamRtmpURLRequest{Peer: f.peer()})
	if err != nil {
		t.Fatalf("getGroupCallStreamRtmpUrl: %v", err)
	}
	creds := urlOut.(*tg.PhoneGroupCallStreamRtmpURL)
	if creds.URL != "rtmp://203.0.113.7:2400/live" || creds.Key == "" {
		t.Fatalf("rtmp creds = %+v", creds)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallStreamRtmpURLRequest{Peer: f.peer()}); !isRPCError(err, 400, "CHAT_ADMIN_REQUIRED") {
		t.Fatalf("member rtmp url err = %v", err)
	}
	if _, err := replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.PhoneGetGroupCallStreamRtmpURLRequest{Peer: f.peer()}); !isRPCError(err, 400, "PEER_ID_INVALID") {
		t.Fatalf("outsider rtmp url err = %v", err)
	}
	revOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneGetGroupCallStreamRtmpURLRequest{Peer: f.peer(), Revoke: true})
	if err != nil {
		t.Fatalf("revoke rtmp key: %v", err)
	}
	if revOut.(*tg.PhoneGroupCallStreamRtmpURL).Key == creds.Key {
		t.Fatal("revoke did not rotate key")
	}
	if !live.dropped[f.groupID] {
		t.Fatal("revoke did not drop live stream channel")
	}

	// Member join: stream params without credentials.
	memberJoin := joinBasicGroupCall(t, f, f.bob, call, 5002)
	connM := findCallUpdateOrFail[*tg.UpdateGroupCallConnection](t, memberJoin)
	var pM rtmpConnectionParams
	if err := json.Unmarshal([]byte(connM.Params.Data), &pM); err != nil {
		t.Fatalf("parse member rtmp params: %v", err)
	}
	if !pM.Stream || !pM.Rtmp || pM.RtmpStreamURL != "" || pM.RtmpStreamKey != "" {
		t.Fatalf("member rtmp params = %+v", pM)
	}
	// Viewer rows are force-muted.
	row := findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, memberJoin).Participants[0]
	if !row.Muted || row.CanSelfUnmute {
		t.Fatalf("rtmp viewer row = %+v", row)
	}
	// Admin join carries url/key.
	adminJoin := joinBasicGroupCall(t, f, f.alice, call, 5001)
	connA := findCallUpdateOrFail[*tg.UpdateGroupCallConnection](t, adminJoin)
	var pA rtmpConnectionParams
	if err := json.Unmarshal([]byte(connA.Params.Data), &pA); err != nil {
		t.Fatalf("parse admin rtmp params: %v", err)
	}
	if !pA.Stream || !pA.Rtmp || pA.RtmpStreamURL == "" || pA.RtmpStreamKey == "" {
		t.Fatalf("admin rtmp params = %+v", pA)
	}

	// Stream part fetch via upload.getFile(inputGroupCallStream).
	live.channels[f.groupID] = []livestream.LiveStreamChannel{{Channel: 1, Scale: 0, LastTimestampMs: 3000}}
	live.parts[f.groupID] = map[int64][]byte{3000: []byte("SEGMENT-BYTES-0123456789")}
	loc := func(timeMs int64) *tg.InputGroupCallStream {
		return &tg.InputGroupCallStream{Call: input, TimeMs: timeMs, Scale: 0}
	}
	getFile := func(actor *database.User, l tg.InputFileLocationClass, offset int64, limit int) (tg.UploadFileClass, error) {
		return callGetFileOffsetLimit(t, f.d, testSession(actor.ID), l, offset, limit)
	}
	uf, err := getFile(f.bob, loc(3000), 0, 8)
	if err != nil {
		t.Fatalf("getFile stream: %v", err)
	}
	if string(uf.(*tg.UploadFile).Bytes) != "SEGMENT-" {
		t.Fatalf("stream chunk = %q", uf.(*tg.UploadFile).Bytes)
	}
	uf, err = getFile(f.bob, loc(3000), 8, 1<<17)
	if err != nil {
		t.Fatalf("getFile stream tail: %v", err)
	}
	if string(uf.(*tg.UploadFile).Bytes) != "BYTES-0123456789" {
		t.Fatalf("stream chunk tail = %q", uf.(*tg.UploadFile).Bytes)
	}
	if _, err := getFile(f.bob, loc(4000), 0, 1024); !isRPCError(err, 400, "TIME_TOO_BIG") {
		t.Fatalf("future segment err = %v, want TIME_TOO_BIG", err)
	}
	if _, err := getFile(f.carol, loc(3000), 0, 1024); !isRPCError(err, 403, "GROUPCALL_FORBIDDEN") {
		t.Fatalf("outsider stream err = %v", err)
	}
	chOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneGetGroupCallStreamChannelsRequest{Call: input})
	if err != nil {
		t.Fatalf("getGroupCallStreamChannels: %v", err)
	}
	channels := chOut.(*tg.PhoneGroupCallStreamChannels).Channels
	if len(channels) != 1 || channels[0].Channel != 1 || channels[0].Scale != 0 || channels[0].LastTimestampMs != 3000 {
		t.Fatalf("stream channels = %+v", channels)
	}

	// A regular (non-RTMP) call rejects stream fetch.
	// Discard the RTMP call first so a new one can be created.
	if _, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneDiscardGroupCallRequest{Call: input}); err != nil {
		t.Fatalf("discard rtmp call: %v", err)
	}
	regular, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 2})
	joinBasicGroupCall(t, f, f.bob, regular, 6001)
	regularInput := &tg.InputGroupCall{ID: regular.ID, AccessHash: regular.AccessHash}
	if _, err := getFile(f.bob, &tg.InputGroupCallStream{Call: regularInput, TimeMs: 3000, Scale: 0}, 0, 1024); !isRPCError(err, 400, "GROUPCALL_INVALID") {
		t.Fatalf("regular call stream err = %v", err)
	}
}

func callGetFileOffsetLimit(t *testing.T, d *Dispatcher, sess *mtp.Session, loc tg.InputFileLocationClass, offset int64, limit int) (tg.UploadFileClass, error) {
	t.Helper()
	req := &tg.UploadGetFileRequest{Location: loc, Offset: offset, Limit: limit}
	out, err := callRawRPCErr(t, d, sess, req)
	if err != nil {
		return nil, err
	}
	file, ok := out.(tg.UploadFileClass)
	if !ok {
		t.Fatalf("getFile returned %T", out)
	}
	return file, nil
}

func TestBasicGroupCallSweeper(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	now := time.Unix(1_700_000_000, 0)
	f.d.SetGroupCallClock(func() time.Time { return now })
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	joinBasicGroupCall(t, f, f.alice, call, 9001)

	now = now.Add(30 * time.Second)
	f.d.SweepGroupCallsOnce(context.Background(), 45*time.Second)
	if out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9001}}); err != nil || len(out.(groupCallSourceVector)) != 1 {
		t.Fatalf("participant swept too early: %v err=%v", out, err)
	}
	// Heartbeat refreshed the watermark: another 30s is still alive.
	now = now.Add(30 * time.Second)
	f.d.SweepGroupCallsOnce(context.Background(), 45*time.Second)
	if out, _ := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9001}}); len(out.(groupCallSourceVector)) != 1 {
		t.Fatalf("heartbeat-refreshed participant swept: %v", out)
	}
	// 46s without heartbeat: swept.
	now = now.Add(46 * time.Second)
	f.d.SweepGroupCallsOnce(context.Background(), 45*time.Second)
	if out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9001}}); err != nil || len(out.(groupCallSourceVector)) != 0 {
		t.Fatalf("stale participant not swept: %v err=%v", out, err)
	}
	// Rejoin recovers.
	joinBasicGroupCall(t, f, f.alice, call, 9002)
	if out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9002}}); err != nil || len(out.(groupCallSourceVector)) != 1 {
		t.Fatalf("rejoin after sweep failed: %v err=%v", out, err)
	}
}

func TestBasicGroupCallPresentation(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{Peer: f.peer(), RandomID: 1})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	joinBasicGroupCall(t, f, f.alice, call, 9001)

	out, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneJoinGroupCallPresentationRequest{
		Call: input, Params: groupCallTestJoinParams(t, 9100),
	})
	if err != nil {
		t.Fatalf("joinGroupCallPresentation: %v", err)
	}
	updates := out.(*tg.Updates)
	conn := findCallUpdateOrFail[*tg.UpdateGroupCallConnection](t, updates)
	if !conn.Presentation {
		t.Fatal("presentation connection missing presentation flag")
	}
	var params struct {
		Video struct {
			Endpoint string `json:"endpoint"`
		} `json:"video"`
	}
	if err := json.Unmarshal([]byte(conn.Params.Data), &params); err != nil {
		t.Fatalf("parse presentation params: %v", err)
	}
	if params.Video.Endpoint != "presentation-9100" {
		t.Fatalf("presentation endpoint = %q", params.Video.Endpoint)
	}
	row := findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, updates).Participants[0]
	if pv, ok := row.GetPresentation(); !ok || pv.Endpoint != "presentation-9100" {
		t.Fatalf("participant presentation = %+v ok=%v", pv, ok)
	}
	// checkGroupCall keeps presentation audio_source ssrcs.
	if chk, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneCheckGroupCallRequest{Call: input, Sources: []int{9001, 9100}}); err != nil || len(chk.(groupCallSourceVector)) != 2 {
		t.Fatalf("checkGroupCall with presentation = %v err=%v", chk, err)
	}
	// Leave presentation clears the field.
	leaveOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneLeaveGroupCallPresentationRequest{Call: input})
	if err != nil {
		t.Fatalf("leaveGroupCallPresentation: %v", err)
	}
	row = findCallUpdateOrFail[*tg.UpdateGroupCallParticipants](t, leaveOut.(*tg.Updates)).Participants[0]
	if _, ok := row.GetPresentation(); ok {
		t.Fatalf("presentation still set after leave: %+v", row)
	}
}

var _ = errors.Is
