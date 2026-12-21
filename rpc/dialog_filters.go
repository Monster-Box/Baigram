package rpc

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	dialogFilterIDMin    = 2
	dialogFilterIDMax    = 255
	dialogFilterTitleMax = 64
	dialogFilterPeersMax = 100
	dialogFilterOrderMax = 100
)

func validDialogFilterID(id int) bool {
	return id >= dialogFilterIDMin && id <= dialogFilterIDMax
}

// folders with default filter first
func (d *Dispatcher) listDialogFilters(ctx context.Context, viewerID int64, st *database.Store) ([]tg.DialogFilterClass, error) {
	rows, err := st.ListDialogFilters(ctx, viewerID)
	if err != nil {
		return nil, err
	}
	out := make([]tg.DialogFilterClass, 0, len(rows)+1)
	out = append(out, &tg.DialogFilterDefault{})
	for _, r := range rows {
		var f tg.DialogFilter
		if err := f.Decode(&bin.Buffer{Buf: r.Raw}); err != nil {
			continue
		}
		out = append(out, &f)
	}
	return out, nil
}

func dialogFilterPush(upd tg.UpdateClass) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{upd},
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func dialogFilterEmpty(df *tg.DialogFilter) bool {
	return !df.Contacts && !df.NonContacts && !df.Groups && !df.Broadcasts && !df.Bots &&
		len(df.IncludePeers) == 0 && len(df.PinnedPeers) == 0
}

func registerDialogFilterHandlers(d *Dispatcher) {
	// updateDialogFilter
	if err := d.table.Add(layerx.SymMessagesUpdateDialogFilter, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesUpdateDialogFilterRequest)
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
		if !validDialogFilterID(req.ID) {
			return nil, authErr(400, "FILTER_ID_INVALID")
		}
		now := int(time.Now().Unix())
		raw, has := req.GetFilter()
		if !has || raw == nil {
			if err := st.DeleteDialogFilter(ctx, viewerID, req.ID); err != nil {
				return nil, err
			}
			if _, err := st.RecordDialogFilterUpdate(ctx, viewerID, req.ID, nil, now); err != nil {
				return nil, err
			}
			upd := &tg.UpdateDialogFilter{ID: req.ID}
			pushed := dialogFilterPush(upd)
			d.asyncPush(viewerID, func() {
				d.pushToUser(viewerID, pushed)
			})
			return &tg.BoolTrue{}, nil
		}
		df, ok := raw.(*tg.DialogFilter)
		if !ok {
			// chatlist unsupported
			return nil, authErr(400, "FILTER_NOT_SUPPORTED")
		}
		title := df.Title.Text
		if title == "" {
			return nil, authErr(400, "FILTER_TITLE_EMPTY")
		}
		if utf8.RuneCountInString(title) > dialogFilterTitleMax {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		if len(df.PinnedPeers) > dialogFilterPeersMax || len(df.IncludePeers) > dialogFilterPeersMax || len(df.ExcludePeers) > dialogFilterPeersMax {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		if dialogFilterEmpty(df) {
			return nil, authErr(400, "FILTER_INCLUDE_EMPTY")
		}
		for _, list := range [][]tg.InputPeerClass{df.PinnedPeers, df.IncludePeers, df.ExcludePeers} {
			for _, peer := range list {
				if _, err := resolveUserPeer(ctx, st, peer, viewerID); err != nil {
					return nil, err
				}
			}
		}
		stored := *df
		stored.ID = req.ID
		var buf bin.Buffer
		if err := stored.Encode(&buf); err != nil {
			return nil, err
		}
		if err := st.SaveDialogFilter(ctx, viewerID, req.ID, title, buf.Buf); err != nil {
			if errors.Is(err, database.ErrTooManyDialogFilters) {
				return nil, authErr(400, "LIMIT_INVALID")
			}
			return nil, err
		}
		if _, err := st.RecordDialogFilterUpdate(ctx, viewerID, req.ID, buf.Buf, now); err != nil {
			return nil, err
		}
		upd := &tg.UpdateDialogFilter{ID: req.ID}
		upd.SetFilter(&stored)
		pushed := dialogFilterPush(upd)
		d.asyncPush(viewerID, func() {
			d.pushToUser(viewerID, pushed)
		})
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register updateDialogFilter", "err", err)
	}

	// updateDialogFiltersOrder
	if err := d.table.Add(layerx.SymMessagesUpdateDialogFiltersOrder, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesUpdateDialogFiltersOrderRequest)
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
		// clean order drop default and duplicates
		order := make([]int, 0, len(req.Order))
		seen := make(map[int]bool, len(req.Order))
		for _, id := range req.Order {
			if id < dialogFilterIDMin {
				continue
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			order = append(order, id)
		}
		if len(order) > dialogFilterOrderMax {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		final, err := st.ReorderDialogFilters(ctx, viewerID, order)
		if err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		if _, err := st.RecordDialogFilterOrder(ctx, viewerID, final, now); err != nil {
			return nil, err
		}
		upd := &tg.UpdateDialogFilterOrder{Order: final}
		pushed := dialogFilterPush(upd)
		d.asyncPush(viewerID, func() {
			d.pushToUser(viewerID, pushed)
		})
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register updateDialogFiltersOrder", "err", err)
	}

	// toggleDialogFilterTags
	if err := d.table.Add(layerx.SymMessagesToggleDialogFilterTags, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesToggleDialogFilterTagsRequest)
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
		if err := st.SetDialogFilterTagsEnabled(ctx, viewerID, req.Enabled); err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		if _, err := st.RecordDialogFiltersReload(ctx, viewerID, now); err != nil {
			return nil, err
		}
		pushed := dialogFilterPush(&tg.UpdateDialogFilters{})
		d.asyncPush(viewerID, func() {
			d.pushToUser(viewerID, pushed)
		})
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register toggleDialogFilterTags", "err", err)
	}
}
