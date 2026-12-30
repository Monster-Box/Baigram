package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func searchFilterFlags(filter tg.MessagesFilterClass) (pinnedOnly, unsupported bool) {
	if filter == nil {
		return false, false
	}
	switch filter.(type) {
	case *tg.InputMessagesFilterPinned:
		return true, false
	case *tg.InputMessagesFilterEmpty:
		return false, false
	default:
		return false, true
	}
}

func searchPhoneCallsFilter(filter tg.MessagesFilterClass) (phoneCallsOnly, missedOnly bool) {
	if f, ok := filter.(*tg.InputMessagesFilterPhoneCalls); ok && f != nil {
		return true, f.Missed
	}
	return false, false
}

// searchPhoneCallMessages answers the Calls tab (messages.search with
// inputMessagesFilterPhoneCalls), scoped to the viewer's private calls.
func (d *Dispatcher) searchPhoneCallMessages(ctx context.Context, st *database.Store, viewerID, peerID int64, query string, missedOnly bool, req *tg.MessagesSearchRequest) (layerx.Out, error) {
	limit := int(req.Limit)
	if limit <= 0 || limit > maxPageSize {
		limit = defaultPageSize
	}
	addOffset := int(req.AddOffset)
	if addOffset < 0 {
		addOffset = 0
	}
	total, msgs, err := st.SearchPhoneCallMessages(ctx, viewerID, peerID, query, missedOnly,
		int64(req.OffsetID), int64(req.MaxID), int64(req.MinID), addOffset, limit)
	if err != nil {
		return nil, err
	}
	messages := make([]tg.MessageClass, 0, len(msgs))
	for i := range msgs {
		messages = append(messages, d.messageTL(ctx, st, &msgs[i], viewerID))
	}
	users := d.phoneCallHistoryUsers(ctx, st, viewerID, peerID, msgs)
	if len(messages) < total {
		return &tg.MessagesMessagesSlice{
			Count:    total,
			Messages: messages,
			Chats:    []tg.ChatClass{},
			Users:    users,
		}, nil
	}
	return &tg.MessagesMessages{Messages: messages, Chats: []tg.ChatClass{}, Users: users}, nil
}

func (d *Dispatcher) phoneCallHistoryUsers(ctx context.Context, st *database.Store, viewerID, peerID int64, msgs []database.Message) []tg.UserClass {
	ids := make([]int64, 0, len(msgs)+2)
	seen := make(map[int64]bool, len(msgs)+2)
	add := func(id int64) {
		if id <= 0 || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
	}
	add(viewerID)
	if peerID > 0 {
		add(peerID)
	}
	for i := range msgs {
		add(msgs[i].FromID)
		add(msgs[i].ToID)
	}
	users := make([]tg.UserClass, 0, len(ids))
	for _, id := range ids {
		u, err := st.GetUserByID(ctx, id)
		if err != nil || u == nil {
			continue
		}
		if id != viewerID {
			aliases := d.contactAliasMapFor(ctx, st, viewerID, id)
			users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
			continue
		}
		users = append(users, d.userTLFor(ctx, st, u, viewerID))
	}
	return users
}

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
		phoneCallsOnly, missedOnly := searchPhoneCallsFilter(req.Filter)
		if _, emptyPeer := req.Peer.(*tg.InputPeerEmpty); emptyPeer {
			if !phoneCallsOnly {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			return d.searchPhoneCallMessages(ctx, st, viewerID, 0, req.Q, missedOnly, req)
		}
		var group *database.BasicGroup
		if chatID, isGroup := basicGroupPeerID(req.Peer); isGroup {
			group, err = st.GetBasicGroupViewer(ctx, viewerID, chatID)
			if err != nil {
				return nil, basicGroupError(err)
			}
			if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			pinnedOnly, unsupported := searchFilterFlags(req.Filter)
			_, chatPhotos := req.Filter.(*tg.InputMessagesFilterChatPhotos)
			if phoneCallsOnly || (unsupported && !chatPhotos) {
				return &tg.MessagesMessages{
					Messages: []tg.MessageClass{},
					Chats:    []tg.ChatClass{basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole)},
					Users:    d.usersTLByIDs(ctx, st, viewerID, []int64{viewerID}),
				}, nil
			}
			return d.searchBasicGroupMessages(ctx, st, viewerID, group, req, pinnedOnly, chatPhotos)
		}
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		if phoneCallsOnly {
			return d.searchPhoneCallMessages(ctx, st, viewerID, peer.ID, req.Q, missedOnly, req)
		}

		pinnedOnly, unsupported := searchFilterFlags(req.Filter)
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
