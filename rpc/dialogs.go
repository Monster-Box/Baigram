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

	if err := d.table.Add(layerx.SymMessagesGetDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.MessagesDialogsSlice{
			Count:    0,
			Dialogs:  []tg.DialogClass{},
			Messages: []tg.MessageClass{},
			Chats:    []tg.ChatClass{},
			Users:    []tg.UserClass{},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDialogs", "err", err)
	}

	if err := d.table.Add(layerx.SymUpdatesGetState, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.UpdatesState{Date: int(time.Now().Unix())}, nil
	}); err != nil {
		d.log.Warn("rpc: register getState", "err", err)
	}

	if err := d.table.Add(layerx.SymUpdatesGetDifference, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.UpdatesDifferenceEmpty{Date: int(time.Now().Unix()), Seq: 0}, nil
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
