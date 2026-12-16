package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func registerSearchMessagesHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesSearch, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSearchRequest)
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
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}

		pinnedOnly := false
		unsupported := false
		if req.Filter != nil {
			switch req.Filter.(type) {
			case *tg.InputMessagesFilterPinned:
				pinnedOnly = true
			case *tg.InputMessagesFilterEmpty:
			default:
				unsupported = true
			}
		}
		users := d.pinUsers(ctx, st, viewerID, peer.ID)
		if unsupported {
			return &tg.MessagesMessages{Messages: []tg.MessageClass{}, Chats: []tg.ChatClass{}, Users: users}, nil
		}

		limit := int(req.Limit)
		if limit <= 0 || limit > maxPageSize {
			limit = defaultPageSize
		}
		addOffset := int(req.AddOffset)
		if addOffset < 0 {
			addOffset = 0
		}
		total, msgs, err := st.SearchMessages(ctx, viewerID, peer.ID, req.Q, pinnedOnly,
			int64(req.OffsetID), int64(req.MaxID), int64(req.MinID), addOffset, limit)
		if err != nil {
			return nil, err
		}
		messages := make([]tg.MessageClass, 0, len(msgs))
		for i := range msgs {
			messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
		}
		users = d.appendReplyUsers(ctx, st, users, viewerID, collectReplyInfos(msgs)...)
		users = d.appendForwardUsers(ctx, st, users, viewerID, msgs...)
		users = d.appendContactUsers(ctx, st, users, viewerID, msgs...)
		if len(messages) < total {
			return &tg.MessagesMessagesSlice{
				Count:    total,
				Messages: messages,
				Chats:    []tg.ChatClass{},
				Users:    users,
			}, nil
		}
		return &tg.MessagesMessages{Messages: messages, Chats: []tg.ChatClass{}, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register messages.search", "err", err)
	}
}
