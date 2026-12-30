package rpc

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/sfu"
)

const (
	maxConferenceChainBlockBytes = 64 * 1024
	maxConferenceChainBlocks     = 100

	conferenceChainBlockConstructor            = 0x639a3db6
	conferenceChainBlockServerConstructor      = 0x639a3db7
	conferenceBroadcastCommitConstructor       = 0xd1512ae7
	conferenceBroadcastCommitServerConstructor = 0xd1512ae8
	conferenceBroadcastRevealConstructor       = 0x83f4f9d8
	conferenceBroadcastRevealServerConstructor = 0x83f4f9d9
)

type conferenceCallActionPayload struct {
	CallID            int64   `json:"call_id"`
	AccessHash        int64   `json:"access_hash"`
	Video             bool    `json:"video"`
	OtherParticipants []int64 `json:"other_participants,omitempty"`
}

// publicBaseURL returns the public host configured through LINK (invite
// prefix), falling back to ME_PREFIX when no invite prefix is set.
func publicBaseURL() string {
	p := strings.TrimSpace(invitePrefix())
	if p == "" {
		configMu.RLock()
		p = configMePrefix
		configMu.RUnlock()
	}
	p = strings.TrimRight(p, "/")
	p = strings.TrimSuffix(p, "+")
	return strings.TrimRight(p, "/")
}

func conferenceInviteLink(slug string) string {
	if slug == "" {
		return ""
	}
	base := publicBaseURL()
	if base == "" {
		return ""
	}
	return base + "/call/" + slug + "?slug=" + slug
}

func randomConferenceSlug() (string, error) {
	var buf [18]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf[:]), nil
}

func conferenceInviteRandomID(callID, targetID int64) int64 {
	id := int64(0x636f6e6663616c) // "confcal"
	id ^= callID << 11
	id ^= targetID << 3
	if id == 0 {
		return 0x636f6e66
	}
	return id
}

// ---- fanout ----

func (d *Dispatcher) pushConferenceGroupCallUpdate(ctx context.Context, st *database.Store, call database.GroupCall) {
	recipients, err := st.ConferenceRecipients(ctx, call.ID)
	if err != nil {
		return
	}
	for _, viewerID := range recipients {
		update := d.groupCallUpdateFor(0, call, viewerID, viewerID == call.CreatorUserID)
		out := d.groupCallUpdateContainer(ctx, st, nil, nil, viewerID, []tg.UpdateClass{update}, []int64{call.CreatorUserID})
		d.pushToUser(viewerID, out)
	}
}

func (d *Dispatcher) pushConferenceGroupCallParticipantsUpdate(ctx context.Context, st *database.Store, call database.GroupCall, rows []database.GroupCallParticipant) {
	if len(rows) == 0 {
		return
	}
	userIDs := make([]int64, 0, len(rows))
	for _, p := range rows {
		userIDs = append(userIDs, p.UserID)
	}
	recipients, err := st.ConferenceRecipients(ctx, call.ID)
	if err != nil {
		return
	}
	for _, viewerID := range recipients {
		update := &tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
			Participants: tgGroupCallParticipants(rows, viewerID),
			Version:      call.Version,
		}
		out := d.groupCallUpdateContainer(ctx, st, nil, nil, viewerID, []tg.UpdateClass{update}, userIDs)
		d.pushToUser(viewerID, out)
	}
}

func (d *Dispatcher) pushConferenceChainBlocks(ctx context.Context, st *database.Store, call database.GroupCall, subChainID int, blocks [][]byte, nextOffset int) {
	recipients, err := st.ConferenceRecipients(ctx, call.ID)
	if err != nil {
		return
	}
	for _, viewerID := range recipients {
		d.pushToUser(viewerID, d.conferenceChainBlocksUpdates(ctx, st, viewerID, call, subChainID, blocks, nextOffset))
	}
}

func (d *Dispatcher) conferenceChainBlocksUpdates(ctx context.Context, st *database.Store, viewerID int64, call database.GroupCall, subChainID int, blocks [][]byte, nextOffset int) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{conferenceChainBlocksUpdate(call, subChainID, blocks, nextOffset)},
		Users:   d.groupCallUsers(ctx, st, viewerID, []int64{viewerID}),
		Chats:   []tg.ChatClass{},
		Date:    d.groupCallClockNow(),
		Seq:     0,
	}
}

func conferenceChainBlocksUpdate(call database.GroupCall, subChainID int, blocks [][]byte, nextOffset int) *tg.UpdateGroupCallChainBlocks {
	return &tg.UpdateGroupCallChainBlocks{
		Call:       &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
		SubChainID: subChainID,
		Blocks:     conferenceServerBlocks(subChainID, blocks),
		NextOffset: nextOffset,
	}
}

func conferenceServerBlocks(subChainID int, blocks [][]byte) [][]byte {
	out := make([][]byte, 0, len(blocks))
	for _, block := range blocks {
		out = append(out, conferenceServerBlock(subChainID, block))
	}
	return out
}

func conferenceServerBlock(subChainID int, block []byte) []byte {
	out := append([]byte(nil), block...)
	if len(out) < 4 {
		return out
	}
	constructor := binary.LittleEndian.Uint32(out[:4])
	switch subChainID {
	case 0:
		if constructor == conferenceChainBlockConstructor {
			binary.LittleEndian.PutUint32(out[:4], conferenceChainBlockServerConstructor)
		}
	case 1:
		switch constructor {
		case conferenceBroadcastCommitConstructor:
			binary.LittleEndian.PutUint32(out[:4], conferenceBroadcastCommitServerConstructor)
		case conferenceBroadcastRevealConstructor:
			binary.LittleEndian.PutUint32(out[:4], conferenceBroadcastRevealServerConstructor)
		}
	}
	return out
}

// ---- registration ----

func (d *Dispatcher) registerConferenceCallHandlers() {
	add := func(sym layerx.Sym, name string, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+name, "err", err)
		}
	}
	add(layerx.SymPhoneCreateConferenceCall, "createConferenceCall", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneCreateConferenceCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneCreateConferenceCall(ctx, req)
	})
	add(layerx.SymPhoneInviteConferenceCallParticipant, "inviteConferenceCallParticipant", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneInviteConferenceCallParticipantRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneInviteConferenceCallParticipant(ctx, req)
	})
	add(layerx.SymPhoneDeclineConferenceCallInvite, "declineConferenceCallInvite", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDeclineConferenceCallInviteRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneDeclineConferenceCallInvite(ctx, req.MsgID)
	})
	add(layerx.SymPhoneDeleteConferenceCallParticipants, "deleteConferenceCallParticipants", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDeleteConferenceCallParticipantsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneDeleteConferenceCallParticipants(ctx, req)
	})
	add(layerx.SymPhoneSendConferenceCallBroadcast, "sendConferenceCallBroadcast", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSendConferenceCallBroadcastRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneSendConferenceCallBroadcast(ctx, req)
	})
	add(layerx.SymPhoneGetGroupCallChainBlocks, "getGroupCallChainBlocks", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallChainBlocksRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCallChainBlocks(ctx, req)
	})
}

// ---- handlers ----

func (d *Dispatcher) onPhoneCreateConferenceCall(ctx context.Context, req *tg.PhoneCreateConferenceCallRequest) (layerx.Out, error) {
	if req == nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	randomID := int64(req.RandomID)
	var call database.GroupCall
	created := false
	for attempt := 0; attempt < 8; attempt++ {
		id, err := randomPositiveInt64()
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		accessHash, err := randomPositiveInt64()
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		slug, err := randomConferenceSlug()
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		call, err = st.CreateConferenceCall(ctx, database.GroupCall{
			ID:            id,
			AccessHash:    accessHash,
			CreatorUserID: userID,
			Kind:          database.GroupCallKindConference,
			Version:       1,
			CreatedAt:     now,
			InviteSlug:    slug,
			InviteLink:    conferenceInviteLink(slug),
			RandomID:      randomID,
		})
		if err == nil {
			created = true
			break
		}
		if !errors.Is(err, database.ErrGroupCallInvalid) {
			return nil, groupCallErr(err)
		}
	}
	if !created {
		return nil, authErr(500, "INTERNAL")
	}
	out := d.groupCallUpdateContainer(ctx, st, nil, nil, userID,
		[]tg.UpdateClass{d.groupCallUpdateFor(0, call, userID, true)}, []int64{userID})
	if !req.Join {
		return out, nil
	}
	params, ok := req.GetParams()
	if !ok {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	joinReq := &tg.PhoneJoinGroupCallRequest{
		Muted:        req.Muted,
		VideoStopped: req.VideoStopped,
		Call:         &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
		JoinAs:       &tg.InputPeerSelf{},
		Params:       params,
	}
	if pk, ok := req.GetPublicKey(); ok {
		joinReq.SetPublicKey(pk)
	}
	if block, ok := req.GetBlock(); ok {
		joinReq.SetBlock(block)
	}
	joinOut, err := d.onPhoneJoinGroupCall(ctx, joinReq)
	if err != nil {
		return nil, err
	}
	if ju, ok := joinOut.(*tg.Updates); ok && ju != nil {
		out.Updates = append(out.Updates, ju.Updates...)
		out.Users = dedupeUsers(append(out.Users, ju.Users...))
		out.Chats = append(out.Chats, ju.Chats...)
	}
	return out, nil
}

func (d *Dispatcher) onPhoneInviteConferenceCallParticipant(ctx context.Context, req *tg.PhoneInviteConferenceCallParticipantRequest) (layerx.Out, error) {
	if req == nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Conference() || !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	target, err := resolveUserRef(ctx, st, req.UserID, scope.userID)
	if err != nil {
		return nil, err
	}
	if target == nil || target.ID == 0 || target.ID == scope.userID || isVenueBotID(target.ID) {
		return nil, authErr(400, "USER_ID_INVALID")
	}
	if p, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, target.ID); err != nil {
		return nil, authErr(500, "INTERNAL")
	} else if found && !p.Left {
		return nil, authErr(400, "USER_ALREADY_PARTICIPANT")
	}
	now := d.groupCallClockNow()
	randomID := conferenceInviteRandomID(scope.call.ID, target.ID)
	payload, err := json.Marshal(conferenceCallActionPayload{
		CallID:            scope.call.ID,
		AccessHash:        scope.call.AccessHash,
		Video:             req.Video,
		OtherParticipants: []int64{scope.userID},
	})
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	var videoFlag int32
	if req.Video {
		videoFlag = 1
	}
	res, err := st.AddServiceMessageRandom(ctx, database.ServiceMessageRequest{
		FromID:     scope.userID,
		ToID:       target.ID,
		Text:       string(payload),
		Action:     database.ServiceActionConferenceCall,
		ActionInt:  videoFlag,
		ActionLong: scope.call.ID,
		RandomID:   randomID,
		Date:       now,
		NoTTL:      true,
	})
	if err != nil {
		if errors.Is(err, database.ErrRandomIDDuplicate) {
			return nil, authErr(400, "RANDOM_ID_DUPLICATE")
		}
		return nil, authErr(500, "INTERNAL")
	}
	if _, err := st.CreateConferenceInvite(ctx, database.GroupCallInvite{
		CallID:        scope.call.ID,
		InviterUserID: scope.userID,
		InviteeUserID: target.ID,
		MessageID:     res.Message.ID,
		Status:        database.GroupCallInvitePending,
		Video:         req.Video,
		CreatedAt:     now,
		UpdatedAt:     now,
	}); err != nil {
		return nil, groupCallErr(err)
	}
	if res.Dup {
		updates := make([]tg.UpdateClass, 0, 2)
		if res.Message.RandomID != 0 {
			updates = append(updates, &tg.UpdateMessageID{ID: int(res.Message.ID), RandomID: res.Message.RandomID})
		}
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, res.Message, scope.userID),
			Pts:      res.SenderPts,
			PtsCount: 1,
		})
		return &tg.Updates{
			Updates: updates,
			Users:   d.pinUsers(ctx, st, scope.userID, target.ID),
			Chats:   []tg.ChatClass{},
			Date:    res.Message.Date,
			Seq:     0,
		}, nil
	}
	out, ok := d.messagePushUpdates(ctx, st, res.Message, scope.userID, res.SenderPts)
	if !ok {
		out = &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateNewMessage{
				Message:  d.messageTL(ctx, st, res.Message, scope.userID),
				Pts:      res.SenderPts,
				PtsCount: 1,
			}},
			Users: d.pinUsers(ctx, st, scope.userID, target.ID),
			Chats: []tg.ChatClass{},
			Date:  res.Message.Date,
			Seq:   0,
		}
		if res.Message.RandomID != 0 {
			out.Updates = append([]tg.UpdateClass{&tg.UpdateMessageID{ID: int(res.Message.ID), RandomID: res.Message.RandomID}}, out.Updates...)
		}
	}
	d.history.invalidate(scope.userID, target.ID)
	d.history.invalidate(target.ID, scope.userID)
	d.dialogs.invalidate(scope.userID)
	d.dialogs.invalidate(target.ID)
	d.pushMessageTo(ctx, st, res.Message, target.ID, res.PeerPts)
	return out, nil
}

func (d *Dispatcher) onPhoneDeclineConferenceCallInvite(ctx context.Context, msgID int) (layerx.Out, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	call, inv, found, err := st.GetGroupCallByInviteMessage(ctx, userID, int64(msgID))
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !found || !call.Conference() {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	now := d.groupCallClockNow()
	if _, _, err := st.SetConferenceInviteStatus(ctx, call.ID, userID, int64(msgID), database.GroupCallInviteDeclined, now); err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	d.pushConferenceGroupCallUpdate(ctx, st, call)
	update := d.groupCallUpdateFor(0, call, userID, userID == call.CreatorUserID)
	return d.groupCallUpdateContainer(ctx, st, nil, nil, userID, []tg.UpdateClass{update},
		[]int64{inv.InviterUserID, inv.InviteeUserID}), nil
}

func (d *Dispatcher) onPhoneDeleteConferenceCallParticipants(ctx context.Context, req *tg.PhoneDeleteConferenceCallParticipantsRequest) (layerx.Out, error) {
	if req == nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	if len(req.IDs) == 0 || len(req.IDs) > 100 {
		return nil, authErr(400, "LIMIT_INVALID")
	}
	if len(req.Block) > maxConferenceChainBlockBytes {
		return nil, authErr(400, "LIMIT_INVALID")
	}
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Conference() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if req.OnlyLeft == req.Kick {
		return nil, authErr(400, "BAD_REQUEST")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if req.OnlyLeft && !scope.canManage() {
		self, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if !found || self.Left {
			return nil, authErr(403, "GROUPCALL_FORBIDDEN")
		}
	}
	for _, targetID := range req.IDs {
		if targetID <= 0 {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		if req.Kick && targetID != scope.userID && !scope.canManage() {
			return nil, authErr(403, "GROUPCALL_FORBIDDEN")
		}
	}
	now := d.groupCallClockNow()
	result, err := st.RemoveConferenceCallParticipants(ctx, database.RemoveConferenceCallParticipantsRequest{
		CallID:        scope.call.ID,
		AuthorUserID:  scope.userID,
		TargetUserIDs: req.IDs,
		OnlyLeft:      req.OnlyLeft,
		Kick:          req.Kick,
		Block:         req.Block,
		Now:           now,
	})
	if err != nil {
		return nil, groupCallErr(err)
	}
	if result.ChainBlockAppended {
		block := result.ChainBlock
		blocks := [][]byte{block.Block}
		d.pushConferenceChainBlocks(ctx, st, result.Call, block.SubChainID, blocks, block.Offset+1)
	}
	if len(result.ParticipantsChanged) > 0 {
		d.pushConferenceGroupCallParticipantsUpdate(ctx, st, result.Call, result.ParticipantsChanged)
		d.pushConferenceGroupCallUpdate(ctx, st, result.Call)
		for _, p := range result.ParticipantsChanged {
			_ = d.sfuService().Leave(ctx, scope.call.ID, p.UserID, sfu.EndpointMain)
		}
		if !result.Call.Active() {
			_ = d.sfuService().CloseRoom(ctx, result.Call.ID)
		}
	}
	out := d.groupCallUpdateContainer(ctx, st, nil, nil, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: result.Call.ID, AccessHash: result.Call.AccessHash},
			Participants: tgGroupCallParticipants(result.ParticipantsChanged, scope.userID),
			Version:      result.Call.Version,
		},
	}, req.IDs)
	if result.ChainBlockAppended {
		block := result.ChainBlock
		out.Updates = append(out.Updates, conferenceChainBlocksUpdate(result.Call, block.SubChainID, [][]byte{block.Block}, block.Offset+1))
	}
	return out, nil
}

func (d *Dispatcher) onPhoneSendConferenceCallBroadcast(ctx context.Context, req *tg.PhoneSendConferenceCallBroadcastRequest) (layerx.Out, error) {
	if req == nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	if len(req.Block) == 0 || len(req.Block) > maxConferenceChainBlockBytes {
		return nil, authErr(400, "LIMIT_INVALID")
	}
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Conference() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	p, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !found || p.Left {
		return nil, authErr(400, "GROUPCALL_JOIN_MISSING")
	}
	now := d.groupCallClockNow()
	block, err := st.AppendGroupCallChainBlock(ctx, database.GroupCallChainBlock{
		CallID:       scope.call.ID,
		SubChainID:   1,
		Offset:       -1,
		AuthorUserID: scope.userID,
		Block:        req.Block,
		CreatedAt:    now,
	})
	if err != nil {
		return nil, groupCallErr(err)
	}
	nextOffset := block.Offset + 1
	blocks := [][]byte{block.Block}
	d.pushConferenceChainBlocks(ctx, st, scope.call, block.SubChainID, blocks, nextOffset)
	return d.conferenceChainBlocksUpdates(ctx, st, scope.userID, scope.call, block.SubChainID, blocks, nextOffset), nil
}

func (d *Dispatcher) onPhoneGetGroupCallChainBlocks(ctx context.Context, req *tg.PhoneGetGroupCallChainBlocksRequest) (layerx.Out, error) {
	if req == nil {
		return nil, authErr(400, "BAD_REQUEST")
	}
	if req.Offset < database.GroupCallChainBlockLatestOffset {
		return nil, authErr(400, "BAD_REQUEST")
	}
	limit := req.Limit
	if limit <= 0 || limit > maxConferenceChainBlocks {
		limit = maxConferenceChainBlocks
	}
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Conference() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	page, err := st.ListGroupCallChainBlocks(ctx, scope.call.ID, req.SubChainID, req.Offset, limit)
	if err != nil {
		return nil, groupCallErr(err)
	}
	blocks := make([][]byte, 0, len(page.Blocks))
	for _, row := range page.Blocks {
		blocks = append(blocks, row.Block)
	}
	return d.conferenceChainBlocksUpdates(ctx, st, scope.userID, scope.call, req.SubChainID, blocks, page.NextOffset), nil
}
