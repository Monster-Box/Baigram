package rpc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// empty startup answers keep clients on the chat list page instead of 500 loops.
// no dialogs/messages tables yet, so a valid empty slice is the whole story.
func registerEmptyDialogsHandlers(d *Dispatcher) {
	//fix: desktop asks for folders right after login, no handler = 500 retry loop
	if err := d.table.Add(layerx.SymMessagesGetDialogFilters, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		if d.store == nil {
			return &tg.MessagesDialogFilters{Filters: []tg.DialogFilterClass{&tg.DialogFilterDefault{}}}, nil
		}
		filters, err := d.listDialogFilters(ctx, viewerID, d.store)
		if err != nil {
			return nil, err
		}
		tags, err := d.store.GetDialogFilterTagsEnabled(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		return &tg.MessagesDialogFilters{TagsEnabled: tags, Filters: filters}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDialogFilters", "err", err)
	}

	if err := d.table.Add(layerx.SymUpdatesGetState, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		pts, _, date, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if date == 0 {
			date = int(time.Now().Unix())
		}
		return &tg.UpdatesState{Pts: pts, Seq: 0, Date: date}, nil
	}); err != nil {
		d.log.Warn("rpc: register getState", "err", err)
	}

	if err := d.table.Add(layerx.SymUpdatesGetDifference, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UpdatesGetDifferenceRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.updatesGetDifference(ctx, req.Pts)
	}); err != nil {
		d.log.Warn("rpc: register getDifference", "err", err)
	}

	//tdesktop startup fan-out
	registerStartupStubs(d)
}

func (d *Dispatcher) updatesGetDifference(ctx context.Context, reqPts int) (layerx.Out, error) {
	viewerID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	pts, _, date, err := st.GetUserState(ctx, viewerID)
	if err != nil {
		return nil, err
	}
	if date == 0 {
		date = int(time.Now().Unix())
	}
	if reqPts >= pts {
		pendingUpdates, pendingChats, pendingUsers, perr := d.buildPendingJoinRequestsDiff(ctx, st, viewerID)
		if perr != nil {
			return nil, perr
		}
		if len(pendingUpdates) > 0 {
			return &tg.UpdatesDifference{
				NewMessages:  []tg.MessageClass{},
				OtherUpdates: pendingUpdates,
				Chats:        pendingChats,
				Users:        pendingUsers,
				State:        tg.UpdatesState{Pts: pts, Seq: 0, Date: date},
			}, nil
		}
		return &tg.UpdatesDifferenceEmpty{Date: date, Seq: 0}, nil
	}
	if int64(pts)-int64(reqPts) > 10000 {
		return &tg.UpdatesDifferenceTooLong{Pts: pts}, nil
	}
	rows, err := st.UpdatesSince(ctx, viewerID, int64(reqPts), maxPageSize)
	if err != nil {
		return nil, err
	}
	newMessages := make([]tg.MessageClass, 0, len(rows))
	otherUpdates := make([]tg.UpdateClass, 0, len(rows))
	groupIDs := make(map[int64]struct{})
	seen := map[int64]bool{viewerID: true}
	lastPts := pts
	for i := range rows {
		r := &rows[i]
		lastPts = int(r.Pts)
		if r.Kind >= database.UpdateKindNewMessage && r.Kind <= database.UpdateKindDialogPin && r.PeerID > 0 &&
			r.Kind != database.UpdateKindNewMessage && r.Kind != database.UpdateKindEdit &&
			r.Kind != database.UpdateKindReadInbox && r.Kind != database.UpdateKindReadOutbox &&
			r.Kind != database.UpdateKindDelete {
			// NewMessage/Edit/Delete/ReadInbox/ReadOutbox mark their peers only
			// after the message is known to be visible, otherwise hidden
			// messages leak their peer here.
			seen[r.PeerID] = true
		}
		switch r.Kind {
		case database.UpdateKindNewMessage:
			hidden, herr := st.MessageHiddenForAuthKey(ctx, r.MessageID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				continue
			}
			msg, gerr := st.GetVisibleMessage(ctx, viewerID, r.MessageID)
			if gerr != nil {
				otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
				continue
			}
			if msg.ToID <= -1000000000 && msg.ToID > -1000000000000 {
				group, groupErr := st.GetBasicGroupViewer(ctx, viewerID, msg.ToID)
				if groupErr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
			}
			newMessages = append(newMessages, d.messageTL(ctx, st, msg, viewerID))
			seen[msg.FromID] = true
			if msg.ToID <= -1000000000 && msg.ToID > -1000000000000 {
				groupIDs[msg.ToID] = struct{}{}
			} else {
				seen[msg.ToID] = true
			}
			for _, id := range replyUserIDs(msg.Reply) {
				seen[id] = true
			}
			for _, id := range forwardUserIDs(*msg, viewerID) {
				seen[id] = true
			}
			if id := d.contactCardUserID(ctx, st, msg.MediaKind, msg.MediaID); id != 0 {
				seen[id] = true
			}
		case database.UpdateKindEdit:
			// A message invisible to this key must not surface even as an id.
			hidden, herr := st.MessageHiddenForAuthKey(ctx, r.MessageID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				continue
			}
			if r.PeerID <= -1000000000 && r.PeerID > -1000000000000 {
				group, groupErr := st.GetBasicGroupViewer(ctx, viewerID, r.PeerID)
				if groupErr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
			}
			msg, gerr := st.GetVisibleMessage(ctx, viewerID, r.MessageID)
			if gerr != nil {
				otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
				continue
			}
			if msg.ToID <= -1000000000 && msg.ToID > -1000000000000 {
				group, groupErr := st.GetBasicGroupViewer(ctx, viewerID, msg.ToID)
				if groupErr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
			}
			otherUpdates = append(otherUpdates, &tg.UpdateEditMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: int(r.Pts), PtsCount: 1})
			seen[msg.FromID] = true
			seen[msg.ToID] = true
			for _, id := range replyUserIDs(msg.Reply) {
				seen[id] = true
			}
			for _, id := range forwardUserIDs(*msg, viewerID) {
				seen[id] = true
			}
			if id := d.contactCardUserID(ctx, st, msg.MediaKind, msg.MediaID); id != 0 {
				seen[id] = true
			}
		case database.UpdateKindDelete:
			hidden, herr := st.MessageHiddenForAuthKey(ctx, r.MessageID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				continue
			}
			seen[r.PeerID] = true
			otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
		case database.UpdateKindPinnedMessages:
			if !isBasicGroupPeerID(r.PeerID) {
				continue
			}
			hidden, herr := st.MessageHiddenForAuthKey(ctx, r.MessageID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				continue
			}
			group, gerr := st.GetBasicGroupViewer(ctx, viewerID, r.PeerID)
			if gerr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
				continue
			}
			if r.MessageID < group.ViewerAvailableMinID {
				continue
			}
			groupIDs[r.PeerID] = struct{}{}
			pinUpd := &tg.UpdatePinnedMessages{
				Peer:     &tg.PeerChat{ChatID: -r.PeerID},
				Messages: []int{int(r.MessageID)},
				Pts:      int(r.Pts),
				PtsCount: 1,
			}
			pinUpd.SetPinned(len(r.Payload) > 0 && r.Payload[0] == 1)
			otherUpdates = append(otherUpdates, pinUpd)
		case database.UpdateKindReadInbox:
			// Read state is shared per user; clamp the boundary to what this
			// device can actually see so hidden ids never appear in MaxID.
			maxID := r.MessageID
			hidden, herr := st.MessageHiddenForAuthKey(ctx, maxID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				visibleMax, merr := st.MaxVisibleMessageIDAt(ctx, viewerID, r.PeerID, maxID)
				if merr != nil {
					return nil, merr
				}
				if visibleMax <= 0 {
					continue
				}
				maxID = visibleMax
			}
			if isBasicGroupPeerID(r.PeerID) {
				group, gerr := st.GetBasicGroupViewer(ctx, viewerID, r.PeerID)
				if gerr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
				groupIDs[r.PeerID] = struct{}{}
			} else {
				seen[r.PeerID] = true
			}
			stillUnread := 0
			if len(r.Payload) > 0 && maxID == r.MessageID {
				var p struct {
					StillUnread int `json:"still_unread"`
				}
				if err := json.Unmarshal(r.Payload, &p); err == nil {
					stillUnread = p.StillUnread
				}
			} else if n, uerr := st.UnreadCount(ctx, viewerID, r.PeerID, maxID); uerr == nil {
				stillUnread = n
			}
			otherUpdates = append(otherUpdates, &tg.UpdateReadHistoryInbox{Peer: readPeerTL(r.PeerID), MaxID: int(maxID), StillUnreadCount: stillUnread, Pts: int(r.Pts), PtsCount: 1})
		case database.UpdateKindReadOutbox:
			// Like ReadInbox, the outbox boundary is shared per user; clamp it
			// to the largest message visible to this key at or below the
			// recorded boundary so hidden ids never leak through MaxID.
			maxID := r.MessageID
			hidden, herr := st.MessageHiddenForAuthKey(ctx, maxID)
			if herr != nil {
				return nil, herr
			}
			if hidden {
				visibleMax, merr := st.MaxVisibleMessageIDAt(ctx, viewerID, r.PeerID, maxID)
				if merr != nil {
					return nil, merr
				}
				if visibleMax <= 0 {
					continue
				}
				maxID = visibleMax
			}
			if isBasicGroupPeerID(r.PeerID) {
				group, gerr := st.GetBasicGroupViewer(ctx, viewerID, r.PeerID)
				if gerr != nil || !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					continue
				}
				groupIDs[r.PeerID] = struct{}{}
			} else {
				seen[r.PeerID] = true
			}
			otherUpdates = append(otherUpdates, &tg.UpdateReadHistoryOutbox{Peer: readPeerTL(r.PeerID), MaxID: int(maxID), Pts: int(r.Pts), PtsCount: 1})
		case database.UpdateKindDialogPin:
			folderID := int(r.MessageID >> 1)
			pinUpd := &tg.UpdateDialogPinned{Peer: &tg.DialogPeer{Peer: &tg.PeerUser{UserID: r.PeerID}}}
			pinUpd.SetPinned(r.MessageID&1 == 1)
			if folderID != 0 {
				pinUpd.SetFolderID(folderID)
			}
			otherUpdates = append(otherUpdates, pinUpd)
		case database.UpdateKindFolderPeer:
			if len(r.Payload) == 0 {
				continue
			}
			var peers []database.DialogPeerUpdate
			if err := json.Unmarshal(r.Payload, &peers); err != nil || len(peers) == 0 {
				continue
			}
			if len(peers) > 0 {
				folderPeers := make([]tg.FolderPeer, 0, len(peers))
				for _, p := range peers {
					folderPeers = append(folderPeers, tg.FolderPeer{Peer: &tg.PeerUser{UserID: p.PeerID}, FolderID: p.FolderID})
				}
				otherUpdates = append(otherUpdates, &tg.UpdateFolderPeers{
					FolderPeers: folderPeers,
					Pts:         int(r.Pts),
					PtsCount:    1,
				})
			}
		case database.UpdateKindPinnedDialogs:
			if len(r.Payload) == 0 {
				continue
			}
			var peers []int64
			if err := json.Unmarshal(r.Payload, &peers); err != nil {
				continue
			}
			order := make([]tg.DialogPeerClass, 0, len(peers))
			for _, id := range peers {
				order = append(order, &tg.DialogPeer{Peer: &tg.PeerUser{UserID: id}})
			}
			upd := &tg.UpdatePinnedDialogs{Order: order}
			if r.MessageID != 0 {
				upd.SetFolderID(int(r.MessageID))
			}
			otherUpdates = append(otherUpdates, upd)
		case database.UpdateKindArchivePin:
			// folder and pin bits skip legacy rows
			if r.PeerID != 0 || r.MessageID>>1 == 0 {
				continue
			}
			pinUpd := &tg.UpdateDialogPinned{Peer: &tg.DialogPeerFolder{FolderID: int(r.MessageID >> 1)}}
			pinUpd.SetPinned(r.MessageID&1 != 0)
			otherUpdates = append(otherUpdates, pinUpd)
		case database.UpdateKindDialogFilter:
			upd := &tg.UpdateDialogFilter{ID: int(r.MessageID)}
			if len(r.Payload) > 0 {
				var f tg.DialogFilter
				if err := f.Decode(&bin.Buffer{Buf: r.Payload}); err != nil {
					// bad payload skip
					continue
				}
				upd.SetFilter(&f)
			}
			otherUpdates = append(otherUpdates, upd)
		case database.UpdateKindDialogFilterOrder:
			if len(r.Payload) == 0 {
				continue
			}
			var order []int
			if err := json.Unmarshal(r.Payload, &order); err != nil {
				continue
			}
			otherUpdates = append(otherUpdates, &tg.UpdateDialogFilterOrder{Order: order})
		case database.UpdateKindDialogFiltersReload:
			otherUpdates = append(otherUpdates, &tg.UpdateDialogFilters{})
		}
	}
	seenIDs := make([]int64, 0, len(seen))
	for id := range seen {
		if id > 0 {
			seenIDs = append(seenIDs, id)
		}
	}
	d.privacyWarm(ctx, st, seenIDs...)
	users := make([]tg.UserClass, 0, len(seenIDs))
	aliases := d.contactAliasMapFor(ctx, st, viewerID, seenIDs...)
	userRows, err := st.GetUsersByIDs(ctx, seenIDs)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]*database.User, len(userRows))
	for i := range userRows {
		byID[userRows[i].ID] = &userRows[i]
	}
	for _, id := range seenIDs {
		if u := byID[id]; u != nil {
			users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
		}
	}
	chats := make([]tg.ChatClass, 0, len(groupIDs))
	for groupID := range groupIDs {
		group, err := st.GetBasicGroupViewer(ctx, viewerID, groupID)
		if err != nil {
			continue
		}
		if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
			continue
		}
		chats = append(chats, basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole))
	}
	pendingUpdates, pendingChats, pendingUsers, err := d.buildPendingJoinRequestsDiff(ctx, st, viewerID)
	if err != nil {
		return nil, err
	}
	return &tg.UpdatesDifference{
		NewMessages:  newMessages,
		OtherUpdates: append(otherUpdates, pendingUpdates...),
		Chats:        append(chats, pendingChats...),
		Users:        append(users, pendingUsers...),
		State:        tg.UpdatesState{Pts: lastPts, Seq: 0, Date: date},
	}, nil
}

func (d *Dispatcher) buildPendingJoinRequestsDiff(ctx context.Context, st *database.Store, viewerID int64) ([]tg.UpdateClass, []tg.ChatClass, []tg.UserClass, error) {
	groups, err := st.BasicGroupsWithPendingJoinRequests(ctx, viewerID)
	if err != nil {
		return nil, nil, nil, err
	}
	updates := make([]tg.UpdateClass, 0, len(groups))
	chats := make([]tg.ChatClass, 0, len(groups))
	users := make([]tg.UserClass, 0)
	seen := make(map[int64]bool)
	for _, groupID := range groups {
		count, recent, err := st.PendingBasicGroupJoinRequests(ctx, groupID)
		if err != nil || count == 0 {
			continue
		}
		updates = append(updates, &tg.UpdatePendingJoinRequests{
			Peer: &tg.PeerChat{ChatID: -groupID}, RequestsPending: count, RecentRequesters: recent,
		})
		group, err := st.GetBasicGroupViewer(ctx, viewerID, groupID)
		if err == nil {
			chats = append(chats, basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole))
		}
		requesters := make([]int64, 0, len(recent))
		for _, id := range recent {
			if seen[id] || id <= 0 {
				continue
			}
			seen[id] = true
			requesters = append(requesters, id)
		}
		users = d.appendUserIDs(ctx, st, users, viewerID, requesters)
	}
	return updates, chats, users, nil
}

func registerStartupStubs(d *Dispatcher) {
	stubs := []struct {
		sym   layerx.Sym
		build func() layerx.Out
	}{
		//this rpc is not ava now...
		//do not write but....
		//	{layerx.SymContactsGetTopPeers, func() layerx.Out {
		//		return &tg.ContactsTopPeers{
		//			Categories: []tg.TopPeerCategoryPeers{},
		//			Chats:      []tg.ChatClass{},
		//			Users:      []tg.UserClass{},
		//		}
		//	}},
		//	{layerx.SymHelpGetTimezonesList, func() layerx.Out {
		//		return &tg.HelpTimezonesList{Timezones: []tg.Timezone{}, Hash: 0}
		//	}},
		//	{layerx.SymPaymentsGetSavedStarGifts, func() layerx.Out {
		//		return &tg.PaymentsSavedStarGifts{
		//			Count: 0,
		//			Gifts: []tg.SavedStarGift{},
		//			Chats: []tg.ChatClass{},
		//			Users: []tg.UserClass{},
		//		}
		//	}},
		//	{layerx.SymStoriesGetAlbums, func() layerx.Out {
		//		return &tg.StoriesAlbums{Hash: 0, Albums: []tg.StoryAlbum{}}
		//	}},
		//	{layerx.SymStoriesGetPinnedStories, func() layerx.Out {
		//		return &tg.StoriesStories{Count: 0, Stories: []tg.StoryItemClass{}}
		//	}},
		//	{layerx.SymStoriesGetStoriesArchive, func() layerx.Out {
		//		return &tg.StoriesStories{Count: 0, Stories: []tg.StoryItemClass{}}
		//	}},
		//	{layerx.SymUsersGetSavedMusic, func() layerx.Out {
		//		return &tg.UsersSavedMusic{Count: 0, Documents: []tg.DocumentClass{}}
		//	}},
	}
	for _, s := range stubs {
		build := s.build
		if err := d.table.Add(s.sym, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
			return build(), nil
		}); err != nil {
			d.log.Warn("rpc: register startup stub", "sym", layerx.SymName(s.sym), "err", err)
		}
	}
}

func readPeerTL(peerID int64) tg.PeerClass {
	if _, ok := basicGroupLocalID(-peerID); ok && peerID < 0 {
		return &tg.PeerChat{ChatID: -peerID}
	}
	return &tg.PeerUser{UserID: peerID}
}
