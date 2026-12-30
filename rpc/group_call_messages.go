package rpc

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const maxGroupCallEncryptedMessageBytes = 64 * 1024

func (d *Dispatcher) registerGroupCallMessageHandlers() {
	add := func(sym layerx.Sym, name string, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+name, "err", err)
		}
	}
	add(layerx.SymPhoneSendGroupCallMessage, "sendGroupCallMessage", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSendGroupCallMessageRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneSendGroupCallMessage(ctx, req)
	})
	add(layerx.SymPhoneSendGroupCallEncryptedMessage, "sendGroupCallEncryptedMessage", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSendGroupCallEncryptedMessageRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneSendGroupCallEncryptedMessage(ctx, req)
	})
	add(layerx.SymPhoneDeleteGroupCallMessages, "deleteGroupCallMessages", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDeleteGroupCallMessagesRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneDeleteGroupCallMessages(ctx, req)
	})
	add(layerx.SymPhoneDeleteGroupCallParticipantMessages, "deleteGroupCallParticipantMessages", func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDeleteGroupCallParticipantMessagesRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneDeleteGroupCallParticipantMessages(ctx, req)
	})
}

func groupCallMessageInput(call database.GroupCall) *tg.InputGroupCall {
	return &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
}

func (d *Dispatcher) groupCallMessageTL(msg database.GroupCallMessage) tg.GroupCallMessage {
	text := tg.TextWithEntities{Text: msg.Text}
	if len(msg.Entities) > 0 {
		var decoded tg.TextWithEntities
		if err := decoded.Decode(&bin.Buffer{Buf: msg.Entities}); err == nil {
			text = decoded
		}
	}
	from := tg.PeerClass(&tg.PeerUser{UserID: msg.SenderUserID})
	if msg.FromChatID != 0 {
		from = &tg.PeerChat{ChatID: -msg.FromChatID}
	}
	out := tg.GroupCallMessage{
		FromAdmin: msg.FromAdmin,
		ID:        int(msg.ID),
		FromID:    from,
		Date:      msg.Date,
		Message:   text,
	}
	if msg.PaidStars > 0 {
		out.SetPaidMessageStars(msg.PaidStars)
	}
	return out
}

// groupCallMessageRecipients returns every user that should receive in-call
// message updates for the call.
func (d *Dispatcher) groupCallMessageRecipients(ctx context.Context, st *database.Store, scope *groupCallScope) []int64 {
	if scope.call.Conference() {
		recipients, err := st.ConferenceRecipients(ctx, scope.call.ID)
		if err != nil {
			return nil
		}
		return recipients
	}
	ids := make([]int64, 0, len(scope.members))
	for _, member := range scope.members {
		ids = append(ids, member.UserID)
	}
	return ids
}

func (d *Dispatcher) broadcastGroupCallUpdate(ctx context.Context, st *database.Store, scope *groupCallScope, userIDs []int64, build func() tg.UpdateClass) {
	for _, viewerID := range d.groupCallMessageRecipients(ctx, st, scope) {
		out := d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, viewerID, []tg.UpdateClass{build()}, userIDs)
		if viewerID == scope.userID {
			// The sender's current session gets the update in the RPC response
			// (together with updateMessageID); pushing it here as well races
			// with that response and leaves a duplicate message bubble.
			d.pushUpdatesExceptCurrent(ctx, viewerID, out)
			continue
		}
		d.pushToUserAsync(viewerID, out)
	}
}

// groupCallMessageSender resolves the sender identity from the optional
// send_as peer. Only self and (for group admins) the group chat are allowed.
func (d *Dispatcher) groupCallMessageSender(scope *groupCallScope, sendAs tg.InputPeerClass, present bool) (senderUserID, fromChatID int64, fromAdmin bool, err error) {
	senderUserID = scope.userID
	fromAdmin = scope.canManage()
	if !present || sendAs == nil {
		return senderUserID, 0, fromAdmin, nil
	}
	switch v := sendAs.(type) {
	case *tg.InputPeerSelf:
		return senderUserID, 0, fromAdmin, nil
	case *tg.InputPeerUser:
		if v == nil || v.UserID != scope.userID {
			return 0, 0, false, authErr(400, "SEND_AS_PEER_INVALID")
		}
		return senderUserID, 0, fromAdmin, nil
	case *tg.InputPeerChat:
		if v == nil || scope.call.Conference() || scope.group == nil || !scope.canManage() || v.ChatID != -scope.group.ID {
			return 0, 0, false, authErr(400, "SEND_AS_PEER_INVALID")
		}
		return senderUserID, scope.group.ID, true, nil
	default:
		return 0, 0, false, authErr(400, "SEND_AS_PEER_INVALID")
	}
}

func (d *Dispatcher) onPhoneSendGroupCallMessage(ctx context.Context, req *tg.PhoneSendGroupCallMessageRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if !scope.call.MessagesEnabled {
		return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if p, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID); err != nil {
		return nil, authErr(500, "INTERNAL")
	} else if !found || p.Left {
		return nil, authErr(400, "GROUPCALL_JOIN_MISSING")
	}
	sendAs, hasSendAs := req.GetSendAs()
	senderUserID, fromChatID, fromAdmin, err := d.groupCallMessageSender(scope, sendAs, hasSendAs)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Message.Text) == "" {
		return nil, authErr(400, "MESSAGE_EMPTY")
	}
	if utf8.RuneCountInString(req.Message.Text) > maxMessageChars {
		return nil, authErr(400, "MESSAGE_TOO_LONG")
	}
	var entities bin.Buffer
	if err := req.Message.Encode(&entities); err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	msg, _, err := st.CreateGroupCallMessage(ctx, database.GroupCallMessage{
		CallID:       scope.call.ID,
		SenderUserID: senderUserID,
		FromChatID:   fromChatID,
		FromAdmin:    fromAdmin,
		Date:         d.groupCallClockNow(),
		Text:         req.Message.Text,
		Entities:     entities.Buf,
		RandomID:     req.RandomID,
	})
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	var userIDs []int64
	if fromChatID == 0 {
		userIDs = []int64{senderUserID}
	}
	input := groupCallMessageInput(scope.call)
	build := func() tg.UpdateClass {
		return &tg.UpdateGroupCallMessage{Call: input, Message: d.groupCallMessageTL(msg)}
	}
	d.broadcastGroupCallUpdate(ctx, st, scope, userIDs, build)
	response := make([]tg.UpdateClass, 0, 2)
	if req.RandomID != 0 {
		response = append(response, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: req.RandomID})
	}
	response = append(response, build())
	return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
		response, userIDs), nil
}

func (d *Dispatcher) onPhoneSendGroupCallEncryptedMessage(ctx context.Context, req *tg.PhoneSendGroupCallEncryptedMessageRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Conference() || !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if len(req.EncryptedMessage) == 0 {
		return nil, authErr(400, "ENCRYPTED_MESSAGE_INVALID")
	}
	if len(req.EncryptedMessage) > maxGroupCallEncryptedMessageBytes {
		return nil, authErr(400, "DATA_TOO_LONG")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	input := groupCallMessageInput(scope.call)
	payload := append([]byte(nil), req.EncryptedMessage...)
	build := func() tg.UpdateClass {
		return &tg.UpdateGroupCallEncryptedMessage{
			Call:             input,
			FromID:           &tg.PeerUser{UserID: scope.userID},
			EncryptedMessage: payload,
		}
	}
	d.broadcastGroupCallUpdate(ctx, st, scope, []int64{scope.userID}, build)
	return &tg.BoolTrue{}, nil
}

func (d *Dispatcher) groupCallDeletedMessagesUpdates(ctx context.Context, st *database.Store, scope *groupCallScope, ids []int) *tg.Updates {
	if len(ids) == 0 {
		return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID, []tg.UpdateClass{}, nil)
	}
	input := groupCallMessageInput(scope.call)
	build := func() tg.UpdateClass {
		return &tg.UpdateDeleteGroupCallMessages{Call: input, Messages: append([]int(nil), ids...)}
	}
	d.broadcastGroupCallUpdate(ctx, st, scope, nil, build)
	return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
		[]tg.UpdateClass{build()}, nil)
}

func (d *Dispatcher) onPhoneDeleteGroupCallMessages(ctx context.Context, req *tg.PhoneDeleteGroupCallMessagesRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if len(req.Messages) == 0 {
		return nil, authErr(400, "MESSAGE_IDS_EMPTY")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, 0, len(req.Messages))
	for _, id := range req.Messages {
		if id > 0 {
			ids = append(ids, int64(id))
		}
	}
	if len(ids) == 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	existing, err := st.GetGroupCallMessages(ctx, scope.call.ID, ids)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	if !scope.canManage() {
		for _, msg := range existing {
			if msg.SenderUserID != scope.userID || msg.FromChatID != 0 {
				return nil, authErr(403, "MESSAGE_DELETE_FORBIDDEN")
			}
		}
	}
	existingIDs := make([]int64, 0, len(existing))
	for _, msg := range existing {
		existingIDs = append(existingIDs, msg.ID)
	}
	deleted, err := st.DeleteGroupCallMessages(ctx, scope.call.ID, existingIDs)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	return d.groupCallDeletedMessagesUpdates(ctx, st, scope, deleted), nil
}

func (d *Dispatcher) onPhoneDeleteGroupCallParticipantMessages(ctx context.Context, req *tg.PhoneDeleteGroupCallParticipantMessagesRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if !scope.canManage() {
		return nil, authErr(403, "CHAT_ADMIN_REQUIRED")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	var targetUserID, targetChatID int64
	switch v := req.Participant.(type) {
	case *tg.InputPeerSelf:
		targetUserID = scope.userID
	case *tg.InputPeerUser:
		if v == nil || v.UserID <= 0 {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		targetUserID = v.UserID
	case *tg.InputPeerChat:
		if v == nil || scope.group == nil || v.ChatID != -scope.group.ID {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		targetChatID = scope.group.ID
	default:
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	deleted, err := st.DeleteGroupCallParticipantMessages(ctx, scope.call.ID, targetUserID, targetChatID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	return d.groupCallDeletedMessagesUpdates(ctx, st, scope, deleted), nil
}
