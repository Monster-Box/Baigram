package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// empty startup answers keep clients on the chat list page instead of 500 loops.
// no dialogs/messages tables yet, so a valid empty slice is the whole story.
func registerEmptyDialogsHandlers(d *Dispatcher) {
	//fix: desktop asks for folders right after login, no handler = 500 retry loop
	if err := d.table.Add(layerx.SymMessagesGetDialogFilters, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.MessagesDialogFilters{Filters: []tg.DialogFilterClass{}}, nil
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
	seen := map[int64]bool{viewerID: true}
	lastPts := pts
	for i := range rows {
		r := &rows[i]
		lastPts = int(r.Pts)
		seen[r.PeerID] = true
		switch r.Kind {
		case database.UpdateKindNewMessage:
			msg, gerr := st.GetVisibleMessage(ctx, viewerID, r.MessageID)
			if gerr != nil {
				otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
				continue
			}
			newMessages = append(newMessages, d.messageTL(ctx, st, msg, viewerID))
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
		case database.UpdateKindEdit:
			msg, gerr := st.GetVisibleMessage(ctx, viewerID, r.MessageID)
			if gerr != nil {
				otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
				continue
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
			otherUpdates = append(otherUpdates, &tg.UpdateDeleteMessages{Messages: []int{int(r.MessageID)}, Pts: int(r.Pts), PtsCount: 1})
		case database.UpdateKindReadInbox:
			otherUpdates = append(otherUpdates, &tg.UpdateReadHistoryInbox{Peer: &tg.PeerUser{UserID: r.PeerID}, MaxID: int(r.MessageID), StillUnreadCount: 0, Pts: int(r.Pts), PtsCount: 1})
		case database.UpdateKindReadOutbox:
			otherUpdates = append(otherUpdates, &tg.UpdateReadHistoryOutbox{Peer: &tg.PeerUser{UserID: r.PeerID}, MaxID: int(r.MessageID), Pts: int(r.Pts), PtsCount: 1})
		}
	}
	seenIDs := make([]int64, 0, len(seen))
	for id := range seen {
		seenIDs = append(seenIDs, id)
	}
	d.privacyWarm(ctx, st, seenIDs...)
	users := make([]tg.UserClass, 0, len(seenIDs))
	aliases := d.contactAliasMapFor(ctx, st, viewerID, seenIDs...)
	for _, id := range seenIDs {
		if u, err := st.GetUserByID(ctx, id); err == nil {
			users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
		}
	}
	return &tg.UpdatesDifference{
		NewMessages:  newMessages,
		OtherUpdates: otherUpdates,
		Chats:        []tg.ChatClass{},
		Users:        users,
		State:        tg.UpdatesState{Pts: lastPts, Seq: 0, Date: date},
	}, nil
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
