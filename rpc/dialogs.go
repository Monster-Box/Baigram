package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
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
		pts, seq, date, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if date == 0 {
			date = int(time.Now().Unix())
		}
		return &tg.UpdatesState{Pts: pts, Seq: seq, Date: date}, nil
	}); err != nil {
		d.log.Warn("rpc: register getState", "err", err)
	}

	if err := d.table.Add(layerx.SymUpdatesGetDifference, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UpdatesGetDifferenceRequest)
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
		pts, seq, date, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if date == 0 {
			date = int(time.Now().Unix())
		}
		if req.Pts >= pts {
			return &tg.UpdatesDifferenceEmpty{Date: date, Seq: seq}, nil
		}
		msgs, err := st.MessagesSince(ctx, viewerID, int64(req.Pts), maxPageSize)
		if err != nil {
			return nil, err
		}
		newMessages := make([]tg.MessageClass, 0, len(msgs))
		seen := make(map[int64]bool, len(msgs)*2)
		for i := range msgs {
			msg := &msgs[i]
			newMessages = append(newMessages, d.messageTL(ctx, st, msg, viewerID))
			seen[msg.FromID] = true
			seen[msg.ToID] = true
		}
		users := make([]tg.UserClass, 0, len(seen))
		seenIDs := make([]int64, 0, len(seen)+1)
		seenIDs = append(seenIDs, viewerID)
		for id := range seen {
			seenIDs = append(seenIDs, id)
		}
		d.privacyWarm(ctx, st, seenIDs...)
		for id := range seen {
			if u, err := st.GetUserByID(ctx, id); err == nil {
				users = append(users, d.userTLFor(ctx, st, u, viewerID))
			}
		}
		statePts := pts
		if len(msgs) == maxPageSize {
			statePts = int(msgs[len(msgs)-1].ID)
		}
		return &tg.UpdatesDifference{
			NewMessages:  newMessages,
			OtherUpdates: []tg.UpdateClass{},
			Chats:        []tg.ChatClass{},
			Users:        users,
			State:        tg.UpdatesState{Pts: statePts, Seq: seq, Date: date},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDifference", "err", err)
	}

	//fix: tdesktop startup fan-out, empty lists stop the retry loop
	registerStartupStubs(d)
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
