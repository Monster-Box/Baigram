package rpc

import (
	"context"
	"database/sql"
	"errors"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxMessageChars         = 4096
	defaultPageSize         = 50
	maxPageSize             = 100
	scheduleUntilOnline     = 0x7FFFFFFE
	scheduleImmediateWindow = 20
	scheduledLeaseSeconds   = 60
)

func registerMessageHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesSendMessage, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSendMessageRequest)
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
		if req.Message == "" {
			return nil, authErr(400, "MESSAGE_EMPTY")
		}
		if len(utf16.Encode([]rune(req.Message))) > maxMessageChars {
			return nil, authErr(400, "MESSAGE_TOO_LONG")
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		replyToID, err := d.replyToID(ctx, st, viewerID, peer.ID, req.ReplyTo)
		if err != nil {
			return nil, err
		}
		if req.ScheduleRepeatPeriod != 0 {
			return nil, authErr(400, "SCHEDULE_DATE_INVALID")
		}
		if req.ScheduleDate != 0 && (req.ScheduleDate == scheduleUntilOnline || req.ScheduleDate > now+scheduleImmediateWindow) {
			if req.RandomID == 0 {
				return nil, authErr(400, "RANDOM_ID_EMPTY")
			}
			return d.scheduleMessage(ctx, st, viewerID, peer, req, replyToID, now)
		}
		_, _, upd, err := d.sendPrivateMessage(ctx, st, viewerID, peer, privateSend{
			text: req.Message, silent: req.Silent, replyToID: replyToID, randomID: req.RandomID, date: now,
		})
		if err != nil {
			return nil, err
		}
		return upd, nil
	}); err != nil {
		d.log.Warn("rpc: register sendMessage", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetDialogsRequest)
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
		limit := req.Limit
		if limit <= 0 || limit > maxPageSize {
			limit = defaultPageSize
		}
		tops, err := d.dialogs.get(ctx, st, viewerID)
		if err != nil {
			return nil, err
		}
		if len(tops) > limit {
			tops = tops[:limit]
		}
		warmIDs := make([]int64, 0, len(tops)+1)
		warmIDs = append(warmIDs, viewerID)
		for i := range tops {
			msg := &tops[i]
			peerID := msg.FromID
			if viewerID == msg.FromID {
				peerID = msg.ToID
			}
			warmIDs = append(warmIDs, peerID)
		}
		d.privacyWarm(ctx, st, warmIDs...)
		dialogs := make([]tg.DialogClass, 0, len(tops))
		messages := make([]tg.MessageClass, 0, len(tops))
		users := make([]tg.UserClass, 0, len(tops)+1)
		seen := make(map[int64]bool, len(tops)+1)
		if me, err := st.GetUserByID(ctx, viewerID); err == nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
			seen[viewerID] = true
		}
		for i := range tops {
			msg := &tops[i]
			peerID := msg.FromID
			if viewerID == msg.FromID {
				peerID = msg.ToID
			}
			dialogs = append(dialogs, &tg.Dialog{
				Peer:            &tg.PeerUser{UserID: peerID},
				TopMessage:      int(msg.ID),
				ReadInboxMaxID:  int(msg.ID),
				ReadOutboxMaxID: int(msg.ID),
				NotifySettings:  tg.PeerNotifySettings{},
			})
			messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
			if !seen[peerID] {
				seen[peerID] = true
				if u, err := st.GetUserByID(ctx, peerID); err == nil {
					users = append(users, d.userTLFor(ctx, st, u, viewerID))
				}
			}
		}
		return &tg.MessagesDialogs{
			Dialogs:  dialogs,
			Messages: messages,
			Chats:    []tg.ChatClass{},
			Users:    users,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDialogs", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetPeerDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetPeerDialogsRequest)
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
		aliases := d.contactAliasMap(ctx, st, viewerID)
		dialogs := make([]tg.DialogClass, 0, len(req.Peers))
		messages := make([]tg.MessageClass, 0, len(req.Peers))
		users := make([]tg.UserClass, 0, len(req.Peers)+1)
		seen := make(map[int64]bool, len(req.Peers)+1)
		if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
			seen[viewerID] = true
		}
		for _, p := range req.Peers {
			dp, ok := p.(*tg.InputDialogPeer)
			if !ok {
				continue
			}
			peer, err := resolvePeerUser(ctx, st, dp.Peer, viewerID)
			if err != nil {
				continue
			}
			msgs, err := st.GetHistoryPage(ctx, viewerID, peer.ID, 0, 0, 0, 1)
			if err != nil {
				return nil, err
			}
			if len(msgs) == 0 {
				continue
			}
			msg := &msgs[0]
			dialogs = append(dialogs, &tg.Dialog{
				Peer:            &tg.PeerUser{UserID: peer.ID},
				TopMessage:      int(msg.ID),
				ReadInboxMaxID:  int(msg.ID),
				ReadOutboxMaxID: int(msg.ID),
				NotifySettings:  tg.PeerNotifySettings{},
			})
			messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
			if !seen[peer.ID] {
				seen[peer.ID] = true
				users = append(users, d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID))
			}
		}
		pts, seq, date, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if date == 0 {
			date = int(time.Now().Unix())
		}
		return &tg.MessagesPeerDialogs{
			Dialogs:  dialogs,
			Messages: messages,
			Chats:    []tg.ChatClass{},
			Users:    users,
			State:    tg.UpdatesState{Pts: pts, Seq: seq, Date: date},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getPeerDialogs", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetHistory, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetHistoryRequest)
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
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		limit := req.Limit
		if limit <= 0 || limit > maxPageSize {
			limit = defaultPageSize
		}
		var msgs []database.Message
		if req.OffsetID == 0 && req.AddOffset == 0 && limit <= hotHistoryLimit {
			msgs, err = d.history.get(ctx, st, viewerID, peer.ID)
			if err == nil && len(msgs) > limit {
				msgs = msgs[:limit]
			}
		} else {
			msgs, err = st.GetHistoryPage(ctx, viewerID, peer.ID, req.OffsetID, req.AddOffset, req.MaxID, limit)
		}
		if err != nil {
			return nil, err
		}
		messages := make([]tg.MessageClass, 0, len(msgs))
		for i := range msgs {
			messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
		}
		users := []tg.UserClass{d.userTLFor(ctx, st, peer, viewerID)}
		if me, err := st.GetUserByID(ctx, viewerID); err == nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
		}
		return &tg.MessagesMessages{
			Messages: messages,
			Chats:    []tg.ChatClass{},
			Users:    users,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getHistory", "err", err)
	}
}

func (d *Dispatcher) messageTL(ctx context.Context, st *database.Store, m *database.Message, viewerID int64) tg.MessageClass {
	peerID := m.FromID
	if viewerID == m.FromID {
		peerID = m.ToID
	}
	if m.ServiceAction != 0 {
		svc := &tg.MessageService{
			ID:     int(m.ID),
			PeerID: &tg.PeerUser{UserID: peerID},
			Date:   m.Date,
			Action: &tg.MessageActionPinMessage{},
		}
		svc.SetOut(viewerID == m.FromID)
		svc.SetFromID(&tg.PeerUser{UserID: m.FromID})
		if m.ReplyToID != 0 {
			reply := &tg.MessageReplyHeader{}
			reply.SetReplyToMsgID(int(m.ReplyToID))
			svc.SetReplyTo(reply)
		}
		return svc
	}
	msg := &tg.Message{
		ID:      int(m.ID),
		PeerID:  &tg.PeerUser{UserID: peerID},
		Date:    m.Date,
		Message: m.Text,
	}
	msg.SetOut(viewerID == m.FromID)
	msg.SetFromID(&tg.PeerUser{UserID: m.FromID})
	if m.Silent {
		msg.SetSilent(true)
	}
	if d.isPinned(ctx, st, viewerID, peerID, m.ID) {
		msg.SetPinned(true)
	}
	return msg
}

type privateSend struct {
	text      string
	silent    bool
	replyToID int64
	randomID  int64
	date      int
}

func (d *Dispatcher) sendPrivateMessage(ctx context.Context, st *database.Store, viewerID int64, peer *database.User, p privateSend) (*database.Message, bool, *tg.Updates, error) {
	msg, dup, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: viewerID, ToID: peer.ID, Text: p.text, Date: p.date,
		Silent: p.silent, ReplyToID: p.replyToID, RandomID: p.randomID,
	})
	if err != nil {
		if errors.Is(err, database.ErrRandomIDDuplicate) {
			return nil, false, nil, authErr(400, "RANDOM_ID_DUPLICATE")
		}
		return nil, false, nil, err
	}
	d.history.invalidate(viewerID, peer.ID)
	d.history.invalidate(peer.ID, viewerID)
	d.dialogs.invalidate(viewerID)
	d.dialogs.invalidate(peer.ID)
	me, err := st.GetUserByID(ctx, viewerID)
	if err != nil {
		return nil, false, nil, err
	}
	aliases := d.contactAliasMap(ctx, st, viewerID)
	updates := make([]tg.UpdateClass, 0, 2)
	if !dup && p.randomID != 0 {
		updates = append(updates, &tg.UpdateMessageID{ID: int(msg.ID), RandomID: p.randomID})
	}
	updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: int(msg.ID), PtsCount: 1})
	upd := &tg.Updates{
		Updates: updates,
		Users:   []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID), d.userTLFor(ctx, st, me, viewerID)},
		Chats:   []tg.ChatClass{},
		Date:    p.date,
		Seq:     0,
	}
	if !dup {
		d.pushMessageTo(ctx, st, msg, peer.ID)
		if peer.ID != viewerID {
			d.pushMessageTo(ctx, st, msg, viewerID)
		}
	}
	return msg, dup, upd, nil
}

func (d *Dispatcher) replyToID(ctx context.Context, st *database.Store, viewerID, peerID int64, in tg.InputReplyToClass) (int64, error) {
	if in == nil {
		return 0, nil
	}
	reply, ok := in.(*tg.InputReplyToMessage)
	if !ok {
		return 0, nil
	}
	id := int64(reply.ReplyToMsgID)
	if id <= 0 {
		return 0, nil
	}
	if _, err := st.GetMessageInConv(ctx, viewerID, peerID, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		return 0, err
	}
	return id, nil
}

func (d *Dispatcher) pushMessageTo(ctx context.Context, st *database.Store, msg *database.Message, targetID int64) {
	d.asyncPush(targetID, func() {
		d.pushMessageNow(ctx, st, msg, targetID)
	})
}

func (d *Dispatcher) pushMessageNow(ctx context.Context, st *database.Store, msg *database.Message, targetID int64) {
	from, err := st.GetUserByID(ctx, msg.FromID)
	if err != nil {
		return
	}
	to, err := st.GetUserByID(ctx, msg.ToID)
	if err != nil {
		return
	}
	upd := &tg.Updates{
		Updates: []tg.UpdateClass{
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, targetID), Pts: int(msg.ID), PtsCount: 1},
		},
		Users: []tg.UserClass{d.userTLFor(ctx, st, from, targetID), d.userTLFor(ctx, st, to, targetID)},
		Chats: []tg.ChatClass{},
		Date:  msg.Date,
		Seq:   0,
	}
	d.pushToUser(targetID, upd)
}
