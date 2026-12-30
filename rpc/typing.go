package rpc

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func registerTypingHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesSetTyping, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSetTypingRequest)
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
		group, members, err := resolveBasicGroup(ctx, st, viewerID, req.Peer)
		if err != nil {
			d.log.Debug("rpc: setTyping resolve failed", "err", err)
			return &tg.BoolTrue{}, nil
		}
		if group != nil {
			d.setBasicGroupTyping(ctx, st, viewerID, group, members, req.Action)
			return &tg.BoolTrue{}, nil
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			d.log.Debug("rpc: setTyping resolve failed", "err", err)
			return &tg.BoolTrue{}, nil
		}
		if peer.ID == viewerID {
			return &tg.BoolTrue{}, nil
		}
		action := req.Action
		if action == nil {
			action = &tg.SendMessageTypingAction{}
		}
		if interaction, ok := action.(*tg.SendMessageEmojiInteraction); ok && interaction != nil {
			if interaction.MsgID <= 0 {
				return nil, authErr(400, "MESSAGE_ID_INVALID")
			}
			if _, err := st.GetMessageInConv(ctx, viewerID, peer.ID, int64(interaction.MsgID)); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return nil, authErr(400, "MESSAGE_ID_INVALID")
				}
				return nil, err
			}
		}
		upd := &tg.Updates{
			Updates: []tg.UpdateClass{
				&tg.UpdateUserTyping{UserID: viewerID, Action: action},
			},
			Users: []tg.UserClass{},
			Chats: []tg.ChatClass{},
			Date:  int(time.Now().Unix()),
			Seq:   0,
		}
		var pushed int
		if interaction, ok := action.(*tg.SendMessageEmojiInteraction); ok && interaction != nil {
			// 只有能够查看该消息的设备才能接收到更新 默认拒绝
			pushed = d.pushMessageUpdateToUser(ctx, st, peer.ID, int64(interaction.MsgID), upd)
		} else {
			pushed = d.pushToUser(peer.ID, upd)
		}
		//fix: click animation debugging
		switch a := action.(type) {
		case *tg.SendMessageEmojiInteraction:
			d.log.Debug("rpc: setTyping emojiInteraction",
				"from", viewerID, "peer", peer.ID, "pushed", pushed,
				"msg_id", a.MsgID, "emoticon", a.Emoticon, "interaction", a.Interaction.Data)
		case *tg.SendMessageEmojiInteractionSeen:
			d.log.Debug("rpc: setTyping emojiInteractionSeen",
				"from", viewerID, "peer", peer.ID, "pushed", pushed, "emoticon", a.Emoticon)
		default:
			d.log.Debug("rpc: setTyping", "peer", peer.ID, "action", action.TypeName(), "pushed", pushed)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register setTyping", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesReadHistory, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesReadHistoryRequest)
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
		group, members, err := resolveBasicGroup(ctx, st, viewerID, req.Peer)
		if err != nil {
			return nil, err
		}
		if group != nil {
			if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanViewMessages) {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			return d.readBasicGroupHistory(ctx, st, viewerID, group, members, req)
		}
		peer, err := resolvePeerUser(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		topID, err := st.MaxVisibleMessageID(ctx, viewerID, peer.ID)
		if err != nil {
			return nil, err
		}
		maxID := int64(req.MaxID)
		if maxID == 0 || maxID > topID {
			maxID = topID
		}
		if maxID <= 0 {
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil
		}
		now := int(time.Now().Unix())
		ownerPts, peerPts, err := st.MarkReadTx(ctx, viewerID, peer.ID, maxID, now)
		if err != nil {
			return nil, err
		}
		d.pushReadInboxUpdateToUser(ctx, st, viewerID, peer.ID, maxID, ownerPts, now)
		if peer.ID != viewerID {
			//按设备进行过滤
			d.pushReadBoundaryToUser(ctx, st, peer.ID, viewerID, maxID, func(bound int64) bin.Object {
				return &tg.Updates{
					Updates: []tg.UpdateClass{
						&tg.UpdateReadHistoryOutbox{
							Peer:     &tg.PeerUser{UserID: viewerID},
							MaxID:    int(bound),
							Pts:      peerPts,
							PtsCount: 1,
						},
					},
					Users: []tg.UserClass{},
					Chats: []tg.ChatClass{},
					Date:  now,
					Seq:   0,
				}
			})
		}
		d.history.invalidate(viewerID, peer.ID)
		d.history.invalidate(peer.ID, viewerID)
		d.dialogs.invalidate(viewerID)
		d.dialogs.invalidate(peer.ID)
		return &tg.MessagesAffectedMessages{Pts: ownerPts, PtsCount: 1}, nil
	}); err != nil {
		d.log.Warn("rpc: register readHistory", "err", err)
	}
}
