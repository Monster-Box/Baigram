package rpc

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxScheduledPerPeer       = 100
	maxScheduledIDsPerRequest = 100
)

func isBasicGroupPeerID(id int64) bool {
	return id <= database.BasicGroupIDStart && id > -1000000000000
}

// scheduledPeerTL maps a stored peer id (negative for basic groups) to the
// MTProto peer class used in scheduled message updates.
func scheduledPeerTL(peerID int64) tg.PeerClass {
	if isBasicGroupPeerID(peerID) {
		return &tg.PeerChat{ChatID: -peerID}
	}
	return &tg.PeerUser{UserID: peerID}
}

type scheduledPeer struct {
	id      int64
	user    *database.User
	group   *database.BasicGroup
	members []database.BasicGroupMember
}

func (d *Dispatcher) resolveScheduledPeer(ctx context.Context, st *database.Store, viewerID int64, peer tg.InputPeerClass, needMembers bool) (*scheduledPeer, error) {
	if needMembers {
		group, members, err := resolveBasicGroup(ctx, st, viewerID, peer)
		if err != nil {
			return nil, err
		}
		if group != nil {
			return &scheduledPeer{id: group.ID, group: group, members: members}, nil
		}
	} else {
		group, err := resolveBasicGroupViewer(ctx, st, viewerID, peer)
		if err != nil {
			return nil, err
		}
		if group != nil {
			return &scheduledPeer{id: group.ID, group: group}, nil
		}
	}
	user, err := resolvePeerUser(ctx, st, peer, viewerID)
	if err != nil {
		return nil, err
	}
	return &scheduledPeer{id: user.ID, user: user}, nil
}

func (d *Dispatcher) scheduledGroupChatTL(ctx context.Context, st *database.Store, viewerID, peerID int64) tg.ChatClass {
	if !isBasicGroupPeerID(peerID) {
		return nil
	}
	group, err := st.GetBasicGroupViewer(ctx, viewerID, peerID)
	if err != nil || group == nil {
		return nil
	}
	return basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)
}

func registerScheduledHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetScheduledHistory, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetScheduledHistoryRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := d.resolveScheduledPeer(ctx, st, viewerID, req.Peer, false)
		if err != nil {
			return nil, err
		}
		msgs, err := st.ListScheduledMessages(ctx, viewerID, peer.id, nil, maxScheduledPerPeer)
		if err != nil {
			return nil, err
		}
		if req.Hash != 0 && req.Hash == scheduledListHash(msgs) {
			return &tg.MessagesMessagesNotModified{Count: len(msgs)}, nil
		}
		return d.scheduledMessagesResult(ctx, st, viewerID, msgs), nil
	}); err != nil {
		d.log.Warn("rpc: register getScheduledHistory", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetScheduledMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetScheduledMessagesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := d.resolveScheduledPeer(ctx, st, viewerID, req.Peer, false)
		if err != nil {
			return nil, err
		}
		if len(req.ID) > maxScheduledIDsPerRequest {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		if len(req.ID) == 0 {
			return d.scheduledMessagesResult(ctx, st, viewerID, nil), nil
		}
		msgs, err := st.ListScheduledMessages(ctx, viewerID, peer.id, req.ID, maxScheduledPerPeer)
		if err != nil {
			return nil, err
		}
		return d.scheduledMessagesResult(ctx, st, viewerID, msgs), nil
	}); err != nil {
		d.log.Warn("rpc: register getScheduledMessages", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSendScheduledMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSendScheduledMessagesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := d.resolveScheduledPeer(ctx, st, viewerID, req.Peer, true)
		if err != nil {
			return nil, err
		}
		if len(req.ID) > maxScheduledIDsPerRequest {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		now := int(time.Now().Unix())
		if len(req.ID) == 0 {
			return emptyUpdates(now), nil
		}
		pending, err := st.ListScheduledMessages(ctx, viewerID, peer.id, req.ID, maxScheduledPerPeer)
		if err != nil {
			return nil, err
		}
		if peer.group != nil {
			if !basicGroupMemberCan(peer.group, peer.members, viewerID, database.BasicGroupBanViewMessages) {
				return nil, authErr(400, "CHAT_RESTRICTED")
			}
			for _, item := range pending {
				required := uint64(database.BasicGroupBanSendMessages | database.BasicGroupBanSendPlain)
				if item.MediaKind != "" {
					required = database.BasicGroupBanSendMessages | database.BasicGroupBanSendMedia
				}
				if !basicGroupMemberCan(peer.group, peer.members, viewerID, required) {
					return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
				}
			}
		}
		claimed, err := st.ClaimScheduledMessages(ctx, viewerID, peer.id, req.ID, now, now+scheduledLeaseSeconds)
		if err != nil {
			return nil, err
		}
		return d.sendClaimedScheduled(ctx, st, viewerID, peer, claimed, now)
	}); err != nil {
		d.log.Warn("rpc: register sendScheduledMessages", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesDeleteScheduledMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeleteScheduledMessagesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := d.resolveScheduledPeer(ctx, st, viewerID, req.Peer, false)
		if err != nil {
			return nil, err
		}
		if len(req.ID) > maxScheduledIDsPerRequest {
			return nil, authErr(400, "MSG_ID_INVALID")
		}
		now := int(time.Now().Unix())
		if len(req.ID) == 0 {
			return emptyUpdates(now), nil
		}
		deleted, err := st.DeleteScheduledMessages(ctx, viewerID, peer.id, req.ID, now)
		if err != nil {
			return nil, err
		}
		if len(deleted) == 0 {
			return emptyUpdates(now), nil
		}
		ids := make([]int, 0, len(deleted))
		for _, msg := range deleted {
			ids = append(ids, msg.ID)
		}
		upd := deleteScheduledUpdate(scheduledPeerTL(peer.id), ids, nil, now)
		d.pushToUser(viewerID, upd)
		return upd, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteScheduledMessages", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesEditMessage, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesEditMessageRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		text, setText := req.GetMessage()
		if setText {
			if text == "" && req.Media == nil {
				return nil, authErr(400, "MESSAGE_EMPTY")
			}
			if len(utf16.Encode([]rune(text))) > maxMessageChars {
				return nil, authErr(400, "MESSAGE_TOO_LONG")
			}
		}
		group, members, err := resolveBasicGroup(ctx, st, viewerID, req.Peer)
		if err != nil {
			return nil, err
		}
		if group != nil {
			now := int(time.Now().Unix())
			if req.ScheduleRepeatPeriod != 0 {
				return nil, authErr(400, tg.ErrScheduleDateInvalid)
			}
			scheduleDate, hasSchedule := req.GetScheduleDate()
			if hasSchedule && scheduleDate == scheduleUntilOnline {
				return nil, authErr(400, tg.ErrScheduleDateInvalid)
			}
			if hasSchedule && scheduleDate <= 0 {
				hasSchedule = false
			}
			if hasSchedule && scheduleDate < now {
				return nil, authErr(400, tg.ErrScheduleDateInvalid)
			}
			if !hasSchedule {
				return d.editBasicGroupMessage(ctx, st, viewerID, group, members, req, text, setText, now)
			}
			if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanViewMessages|database.BasicGroupBanSendMessages) {
				return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
			}
			switch req.Media.(type) {
			case nil, *tg.InputMediaEmpty, *tg.InputMediaWebPage:
			default:
				return nil, authErr(400, "MEDIA_INVALID")
			}
			entities, err := encodeMessageEntities(req.Entities)
			if err != nil {
				return nil, authErr(400, "BAD_REQUEST")
			}
			msg, err := st.EditScheduledMessage(ctx, database.EditScheduledMessageRequest{
				OwnerID: viewerID, PeerID: group.ID, ID: req.ID,
				Text: text, SetText: setText, Flags: webPageEditFlags(req, setText), Entities: entities,
				ScheduleDate: scheduleDate, SetScheduleDate: hasSchedule,
				SendWhenOnline: false, Date: now,
			})
			if err != nil {
				if errors.Is(err, database.ErrScheduledNotFound) {
					return nil, authErr(400, "MESSAGE_ID_INVALID")
				}
				return nil, err
			}
			me, err := st.GetUserByID(ctx, viewerID)
			if err != nil {
				return nil, err
			}
			users := d.appendReplyUsers(ctx, st, []tg.UserClass{d.userTLFor(ctx, st, me, viewerID)}, viewerID, msg.Reply)
			users = d.appendForwardUsers(ctx, st, users, viewerID, database.Message{FromID: msg.OwnerID, ToID: msg.PeerID, Forward: msg.Forward})
			users = d.appendContactUser(ctx, st, users, viewerID, msg.MediaKind, msg.MediaID)
			upd := &tg.Updates{
				Updates: []tg.UpdateClass{&tg.UpdateNewScheduledMessage{Message: d.scheduledMessageTL(ctx, st, msg, viewerID)}},
				Users:   users,
				Chats:   []tg.ChatClass{basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))},
				Date:    now,
				Seq:     0,
			}
			d.pushToUser(viewerID, upd)
			return upd, nil
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		scheduleDate, hasSchedule := req.GetScheduleDate()
		sendWhenOnline := false
		if hasSchedule && scheduleDate == scheduleUntilOnline {
			sendWhenOnline = true
		} else if hasSchedule && scheduleDate <= 0 {
			hasSchedule = false
		}
		if hasSchedule && !sendWhenOnline && scheduleDate < now {
			return nil, authErr(400, "SCHEDULE_DATE_INVALID")
		}
		if !hasSchedule {
			return d.editRegularMessage(ctx, st, viewerID, peer, req, text, setText, now)
		}
		switch req.Media.(type) {
		case nil, *tg.InputMediaEmpty, *tg.InputMediaWebPage:
		default:
			return nil, authErr(400, "MEDIA_INVALID")
		}
		entities, err := encodeMessageEntities(req.Entities)
		if err != nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		msg, err := st.EditScheduledMessage(ctx, database.EditScheduledMessageRequest{
			OwnerID: viewerID, PeerID: peer.ID, ID: req.ID,
			Text: text, SetText: setText, Flags: webPageEditFlags(req, setText), Entities: entities,
			ScheduleDate: scheduleDate, SetScheduleDate: hasSchedule,
			SendWhenOnline: sendWhenOnline, Date: now,
		})
		if err != nil {
			if errors.Is(err, database.ErrScheduledNotFound) {
				return nil, authErr(400, "MESSAGE_ID_INVALID")
			}
			return nil, err
		}
		me, err := st.GetUserByID(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		aliases := d.contactAliasMap(ctx, st, viewerID)
		users := d.appendReplyUsers(ctx, st, []tg.UserClass{
			d.userTLFor(ctx, st, me, viewerID),
			d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID),
		}, viewerID, msg.Reply)
		users = d.appendForwardUsers(ctx, st, users, viewerID, database.Message{FromID: msg.OwnerID, ToID: msg.PeerID, Forward: msg.Forward})
		users = d.appendContactUser(ctx, st, users, viewerID, msg.MediaKind, msg.MediaID)
		upd := &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateNewScheduledMessage{Message: d.scheduledMessageTL(ctx, st, msg, viewerID)}},
			Users:   users,
			Chats:   []tg.ChatClass{},
			Date:    now,
			Seq:     0,
		}
		d.pushToUser(viewerID, upd)
		return upd, nil
	}); err != nil {
		d.log.Warn("rpc: register editMessage", "err", err)
	}
}

type scheduledSend struct {
	randomID             int64
	text                 string
	silent               bool
	reply                database.ReplyInfo
	forward              database.MessageForward
	forwardSourceID      int64
	forwardSourcePeerID  int64
	forwardDropCaptions  bool
	forwardDropAuthor    bool
	forwardSourceGroupID int64
	mediaKind            string
	mediaID              int64
	mediaFlags           int
	groupedID            int64
	scheduleDate         int
	entities             []byte
}

func (d *Dispatcher) scheduleOutgoing(ctx context.Context, st *database.Store, viewerID int64, peerID int64, p scheduledSend, now int) (*tg.Updates, error) {
	msg, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID:              viewerID,
		PeerID:               peerID,
		RandomID:             p.randomID,
		Text:                 p.text,
		Silent:               p.silent,
		Reply:                p.reply,
		Forward:              p.forward,
		ForwardSourceID:      p.forwardSourceID,
		ForwardSourcePeerID:  p.forwardSourcePeerID,
		ForwardDropCaptions:  p.forwardDropCaptions,
		ForwardDropAuthor:    p.forwardDropAuthor,
		ForwardSourceGroupID: p.forwardSourceGroupID,
		ScheduleDate:         p.scheduleDate,
		SendWhenOnline:       p.scheduleDate == scheduleUntilOnline,
		Date:                 now,
		MediaKind:            p.mediaKind,
		MediaID:              p.mediaID,
		MediaFlags:           p.mediaFlags,
		GroupedID:            p.groupedID,
		Entities:             p.entities,
	})
	if err != nil {
		switch {
		case errors.Is(err, database.ErrScheduledTooMuch):
			return nil, authErr(400, "SCHEDULE_TOO_MUCH")
		case errors.Is(err, database.ErrScheduledOwner):
			return nil, authErr(400, "PEER_ID_INVALID")
		case errors.Is(err, database.ErrRandomIDDuplicate):
			return nil, authErr(500, "RANDOM_ID_DUPLICATE")
		default:
			return nil, err
		}
	}
	out, err := d.scheduledMessageUpdates(ctx, st, viewerID, msg, p.randomID, now)
	if err != nil {
		return nil, err
	}
	d.pushToUser(viewerID, out)
	return out, nil
}

func (d *Dispatcher) scheduledMessageTL(ctx context.Context, st *database.Store, m database.ScheduledMessage, viewerID int64) *tg.Message {
	msg := &tg.Message{
		ID:      m.ID,
		PeerID:  scheduledPeerTL(m.PeerID),
		Date:    m.ScheduleDate,
		Message: m.Text,
	}
	msg.SetOut(m.OwnerID == viewerID)
	msg.SetFromID(&tg.PeerUser{UserID: m.OwnerID})
	if m.Silent {
		msg.SetSilent(true)
	}
	msg.SetFromScheduled(true)
	if m.MediaKind != "" {
		if media := d.messageMediaTL(ctx, st, m.MediaKind, m.MediaID, m.MediaFlags, viewerID); media != nil {
			msg.SetMedia(media)
		}
	}
	if m.GroupedID != 0 {
		msg.SetGroupedID(m.GroupedID)
	}
	if m.MediaFlags&database.MediaFlagInvert != 0 {
		msg.SetInvertMedia(true)
	}
	if m.MediaFlags&database.MediaFlagNoForwards != 0 {
		msg.SetNoforwards(true)
	}
	if ents := decodeMessageEntities(m.Entities); len(ents) > 0 {
		msg.SetEntities(ents)
	}
	if header := d.replyHeaderTL(ctx, st, m.OwnerID, m.PeerID, m.Reply, viewerID); header != nil {
		msg.SetReplyTo(header)
	}
	if fwd := forwardHeaderTL(d.displayScheduledForward(ctx, st, m), m.OwnerID == viewerID && m.PeerID == viewerID); fwd != nil {
		msg.SetFwdFrom(*fwd)
	}
	return msg
}

func (d *Dispatcher) scheduledMessagesResult(ctx context.Context, st *database.Store, viewerID int64, msgs []database.ScheduledMessage) *tg.MessagesMessages {
	out := &tg.MessagesMessages{
		Messages: make([]tg.MessageClass, 0, len(msgs)),
		Chats:    []tg.ChatClass{},
		Users:    make([]tg.UserClass, 0, 2),
	}
	seen := make(map[int64]bool, 2)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
		out.Users = append(out.Users, d.userTLFor(ctx, st, me, viewerID))
		seen[viewerID] = true
	}
	aliases := d.contactAliasMap(ctx, st, viewerID)
	for _, m := range msgs {
		out.Messages = append(out.Messages, d.scheduledMessageTL(ctx, st, m, viewerID))
		if seen[m.PeerID] {
			continue
		}
		if isBasicGroupPeerID(m.PeerID) {
			seen[m.PeerID] = true
			if chat := d.scheduledGroupChatTL(ctx, st, viewerID, m.PeerID); chat != nil {
				out.Chats = append(out.Chats, chat)
			}
			continue
		}
		u, err := st.GetUserByID(ctx, m.PeerID)
		if err != nil || u == nil {
			continue
		}
		seen[m.PeerID] = true
		out.Users = append(out.Users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
	}
	for i := range msgs {
		id := d.contactCardUserID(ctx, st, msgs[i].MediaKind, msgs[i].MediaID)
		if id == 0 || seen[id] {
			continue
		}
		seen[id] = true
		if u, err := st.GetUserByID(ctx, id); err == nil && u != nil {
			out.Users = append(out.Users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
		}
	}
	replies := make([]database.ReplyInfo, 0, len(msgs))
	for i := range msgs {
		if !msgs[i].Reply.Empty() {
			replies = append(replies, msgs[i].Reply)
		}
	}
	out.Users = d.appendReplyUsers(ctx, st, out.Users, viewerID, replies...)
	forwards := make([]database.Message, 0, len(msgs))
	for i := range msgs {
		forwards = append(forwards, database.Message{FromID: msgs[i].OwnerID, ToID: msgs[i].PeerID, Forward: msgs[i].Forward})
	}
	out.Users = d.appendForwardUsers(ctx, st, out.Users, viewerID, forwards...)
	return out
}

func (d *Dispatcher) sendClaimedScheduled(ctx context.Context, st *database.Store, viewerID int64, peer *scheduledPeer, claimed []database.ScheduledMessage, now int) (*tg.Updates, error) {
	if len(claimed) == 0 {
		return emptyUpdates(now), nil
	}
	combined := &tg.Updates{
		Updates: make([]tg.UpdateClass, 0, len(claimed)*3),
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    now,
		Seq:     0,
	}
	deletedIDs := make([]int, 0, len(claimed))
	sentIDs := make([]int, 0, len(claimed))
	releaseFrom := func(start int) {
		for j := start; j < len(claimed); j++ {
			_ = st.ReleaseScheduledMessage(ctx, claimed[j].OwnerID, claimed[j].ID, "send interrupted", now)
		}
	}
	for i, scheduled := range claimed {
		reply := scheduled.Reply
		if !d.replyStillAllowed(ctx, st, scheduled.OwnerID, reply) {
			reply = database.ReplyInfo{}
		}
		if err := d.recheckScheduledForward(ctx, st, scheduled.OwnerID, &scheduled); err != nil {
			if voicePrivacyForbidden(err) {
				if _, derr := st.DeleteScheduledMessages(ctx, scheduled.OwnerID, scheduled.PeerID, []int{scheduled.ID}, now); derr == nil {
					deletedIDs = append(deletedIDs, scheduled.ID)
				} else {
					_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, derr.Error(), now)
				}
				continue
			}
			releaseFrom(i)
			break
		}
		p := privateSend{
			text: scheduled.Text, silent: scheduled.Silent, reply: reply,
			forward: scheduled.Forward, forwardSourceID: scheduled.ForwardSourceID,
			forwardSourcePeerID: scheduled.ForwardSourcePeerID, forwardDropCaptions: scheduled.ForwardDropCaptions,
			forwardDropAuthor: scheduled.ForwardDropAuthor, forwardSourceGroupID: scheduled.ForwardSourceGroupID,
			randomID: scheduled.RandomID, date: now,
			mediaKind: scheduled.MediaKind, mediaID: scheduled.MediaID, mediaFlags: scheduled.MediaFlags,
			groupedID: scheduled.GroupedID, entities: scheduled.Entities,
		}
		var sentID int64
		var upd *tg.Updates
		if peer.group != nil {
			required := uint64(database.BasicGroupBanViewMessages | database.BasicGroupBanSendMessages | database.BasicGroupBanSendPlain)
			if scheduled.MediaKind != "" {
				required = database.BasicGroupBanViewMessages | database.BasicGroupBanSendMessages | database.BasicGroupBanSendMedia
			}
			if !basicGroupMemberCan(peer.group, peer.members, scheduled.OwnerID, required) {
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, "CHAT_WRITE_FORBIDDEN", now)
				releaseFrom(i + 1)
				break
			}
			mediaID, cleanupDice, err := d.prepareScheduledDice(ctx, st, scheduled.OwnerID, scheduled.RandomID, scheduled.MediaKind, scheduled.MediaID)
			if err != nil {
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, err.Error(), now)
				releaseFrom(i + 1)
				break
			}
			p.mediaID = mediaID
			upd, err = d.sendBasicGroupMessage(ctx, st, scheduled.OwnerID, peer.group, peer.members, p)
			if err != nil {
				if cleanupDice != nil {
					cleanupDice()
				}
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, err.Error(), now)
				releaseFrom(i + 1)
				break
			}
			sentID = sentMessageIDFromUpdates(upd)
			if sentID == 0 {
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, "sent message missing", now)
				releaseFrom(i + 1)
				break
			}
			d.pushUpdatesExceptCurrent(ctx, scheduled.OwnerID, upd)
		} else {
			mediaID, cleanupDice, err := d.prepareScheduledDice(ctx, st, scheduled.OwnerID, scheduled.RandomID, scheduled.MediaKind, scheduled.MediaID)
			if err != nil {
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, err.Error(), now)
				releaseFrom(i + 1)
				break
			}
			p.mediaID = mediaID
			msg, _, pUpd, err := d.sendPrivateMessage(ctx, st, scheduled.OwnerID, peer.user, p)
			if err != nil {
				if cleanupDice != nil {
					cleanupDice()
				}
				_ = st.ReleaseScheduledMessage(ctx, scheduled.OwnerID, scheduled.ID, err.Error(), now)
				releaseFrom(i + 1)
				break
			}
			upd = pUpd
			sentID = msg.ID
		}
		if upd != nil {
			combined.Updates = append(combined.Updates, upd.Updates...)
			combined.Users = mergeUsers(combined.Users, upd.Users)
			combined.Chats = mergeChats(combined.Chats, upd.Chats)
		}
		if err := st.MarkScheduledMessageSent(ctx, scheduled.OwnerID, scheduled.ID, sentID, now); err != nil {
			releaseFrom(i + 1)
			break
		}
		deletedIDs = append(deletedIDs, scheduled.ID)
		sentIDs = append(sentIDs, int(sentID))
	}
	if len(deletedIDs) > 0 {
		del := deleteScheduledUpdate(scheduledPeerTL(peer.id), deletedIDs, sentIDs, now)
		combined.Updates = append(combined.Updates, del.Updates...)
		combined.Users = mergeUsers(combined.Users, del.Users)
		combined.Chats = mergeChats(combined.Chats, del.Chats)
		d.pushToUser(viewerID, del)
	}
	return combined, nil
}

func sentMessageIDFromUpdates(upd *tg.Updates) int64 {
	if upd == nil {
		return 0
	}
	for _, item := range upd.Updates {
		if v, ok := item.(*tg.UpdateNewMessage); ok {
			if msg, ok := v.Message.(*tg.Message); ok {
				return int64(msg.ID)
			}
		}
	}
	return 0
}

func deleteScheduledUpdate(peer tg.PeerClass, ids, sentIDs []int, date int) *tg.Updates {
	update := &tg.UpdateDeleteScheduledMessages{
		Peer:     peer,
		Messages: append([]int(nil), ids...),
	}
	if len(sentIDs) > 0 {
		update.SetSentMessages(append([]int(nil), sentIDs...))
	}
	return &tg.Updates{
		Updates: []tg.UpdateClass{update},
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    date,
		Seq:     0,
	}
}

func emptyUpdates(date int) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    date,
		Seq:     0,
	}
}

func mergeUsers(dst, src []tg.UserClass) []tg.UserClass {
	seen := make(map[int64]bool, len(dst))
	for _, u := range dst {
		if user, ok := u.(*tg.User); ok {
			seen[user.ID] = true
		}
	}
	for _, u := range src {
		if user, ok := u.(*tg.User); ok {
			if seen[user.ID] {
				continue
			}
			seen[user.ID] = true
		}
		dst = append(dst, u)
	}
	return dst
}

func mergeChats(dst, src []tg.ChatClass) []tg.ChatClass {
	return append(dst, src...)
}

func scheduledListHash(msgs []database.ScheduledMessage) int64 {
	h := fnv.New64a()
	var buf [8]byte
	for _, m := range msgs {
		binary.LittleEndian.PutUint64(buf[:], uint64(m.ID))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], 0)
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(int64(m.ScheduleDate)))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(int64(m.UpdatedAt)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(m.MediaKind))
		_, _ = h.Write([]byte{0})
		binary.LittleEndian.PutUint64(buf[:], uint64(m.MediaID))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(int64(m.MediaFlags)))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(m.GroupedID))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(m.Text))
		_, _ = h.Write([]byte{0})
	}
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

func (d *Dispatcher) downgradeScheduledForward(ctx context.Context, st *database.Store, ownerID int64, fwd database.MessageForward) (database.MessageForward, error) {
	if fwd.FromID == 0 {
		return fwd, nil
	}
	allowed, err := d.forwardAuthorLinkAllowed(ctx, st, fwd.FromID, ownerID)
	if err != nil {
		return fwd, err
	}
	if allowed {
		return fwd, nil
	}
	name := fwd.FromName
	if name == "" {
		name, err = forwardAuthorName(ctx, st, fwd.FromID)
		if err != nil {
			return fwd, err
		}
	}
	fwd.FromID = 0
	fwd.FromName = name
	fwd.SavedFromID = 0
	fwd.SavedFromMsgID = 0
	fwd.SavedOut = false
	fwd.SavedFromUserID = 0
	fwd.SavedFromUserName = ""
	fwd.SavedDate = 0
	return fwd, nil
}

func (d *Dispatcher) displayScheduledForward(ctx context.Context, st *database.Store, m database.ScheduledMessage) database.MessageForward {
	if m.Forward.FromID == 0 {
		return m.Forward
	}
	fwd, err := d.downgradeScheduledForward(ctx, st, m.OwnerID, m.Forward)
	if err != nil {
		return m.Forward
	}
	return fwd
}

func (d *Dispatcher) recheckScheduledForward(ctx context.Context, st *database.Store, ownerID int64, item *database.ScheduledMessage) error {
	fwd, err := d.downgradeScheduledForward(ctx, st, ownerID, item.Forward)
	if err != nil {
		return err
	}
	item.Forward = fwd
	if item.MediaKind != "" && !isBasicGroupPeerID(item.PeerID) {
		if err := d.checkVoicePrivacy(ctx, st, ownerID, item.PeerID, item.MediaFlags); err != nil {
			return err
		}
	}
	return nil
}

func voicePrivacyForbidden(err error) bool {
	var rpcErr *tgerr.Error
	return errors.As(err, &rpcErr) && rpcErr.Message == "VOICE_MESSAGES_FORBIDDEN"
}
