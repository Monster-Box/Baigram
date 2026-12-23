package rpc

import (
	"context"
	"sort"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const customFolderPinnedLimit = 100

// decode stored filter
func decodeDialogFilterBytes(raw []byte) (*tg.DialogFilter, bool) {
	var f tg.DialogFilter
	if err := f.Decode(&bin.Buffer{Buf: raw}); err != nil {
		return nil, false
	}
	return &f, true
}

// stored custom folder
func (d *Dispatcher) loadCustomFilter(ctx context.Context, st *database.Store, viewerID int64, id int) (*tg.DialogFilter, bool, error) {
	row, found, err := st.GetDialogFilter(ctx, viewerID, id)
	if err != nil || !found {
		return nil, found, err
	}
	f, ok := decodeDialogFilterBytes(row.Raw)
	if !ok {
		return nil, false, nil
	}
	return f, true, nil
}

// user ids from filter peers
func filterPeerIDs(list []tg.InputPeerClass, viewerID int64) (map[int64]bool, []int64) {
	set := make(map[int64]bool, len(list))
	order := make([]int64, 0, len(list))
	for _, p := range list {
		var id int64
		switch v := p.(type) {
		case *tg.InputPeerUser:
			id = v.UserID
		case *tg.InputPeerSelf:
			id = viewerID
		default:
			continue
		}
		if id == 0 || set[id] {
			continue
		}
		set[id] = true
		order = append(order, id)
	}
	return set, order
}

// filter predicate
func customFilterMatches(f *tg.DialogFilter, peerID int64, isContact bool, meta database.DialogMeta, unread int,
	pinned, include, exclude map[int64]bool) bool {
	if exclude[peerID] {
		return false
	}
	if !pinned[peerID] && !include[peerID] {
		hasCategory := f.Contacts || f.NonContacts || f.Groups || f.Broadcasts || f.Bots
		if !hasCategory {
			return false
		}
		matched := (f.Contacts && isContact) || (f.NonContacts && !isContact)
		if !matched {
			return false
		}
	}
	if f.ExcludeArchived && meta.FolderID == database.FolderArchive {
		return false
	}
	if f.ExcludeRead && unread == 0 {
		return false
	}
	// exclude muted not supported
	return true
}

type customFilterCtx struct {
	pinnedSet  map[int64]bool
	pinnedList []int64
	includeSet map[int64]bool
	excludeSet map[int64]bool
	contacts   map[int64]bool
}

func (d *Dispatcher) loadCustomFilterCtx(ctx context.Context, st *database.Store, viewerID int64, f *tg.DialogFilter) (*customFilterCtx, error) {
	fc := &customFilterCtx{}
	fc.pinnedSet, fc.pinnedList = filterPeerIDs(f.PinnedPeers, viewerID)
	fc.includeSet, _ = filterPeerIDs(f.IncludePeers, viewerID)
	fc.excludeSet, _ = filterPeerIDs(f.ExcludePeers, viewerID)
	contactIDs, err := st.ContactIDs(ctx, viewerID)
	if err != nil {
		return nil, err
	}
	fc.contacts = make(map[int64]bool, len(contactIDs))
	for _, id := range contactIDs {
		fc.contacts[id] = true
	}
	return fc, nil
}

func (fc *customFilterCtx) matches(f *tg.DialogFilter, peerID int64, meta database.DialogMeta, unread int) bool {
	return customFilterMatches(f, peerID, fc.contacts[peerID], meta, unread, fc.pinnedSet, fc.includeSet, fc.excludeSet)
}

// evaluate folder with main list pagination
func (d *Dispatcher) customFolderDialogs(ctx context.Context, st *database.Store, viewerID int64, f *tg.DialogFilter,
	excludePinned bool, offsetID, offsetDate, limit int) ([]tg.DialogClass, []tg.MessageClass, []tg.UserClass, []dialogHashEntry, int, error) {
	fc, err := d.loadCustomFilterCtx(ctx, st, viewerID, f)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	// load all dialogs and unread counts
	tops, err := st.AllDialogTops(ctx, viewerID, 0)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	type topInfo struct {
		id   int64
		date int
	}
	cand := make(map[int64]topInfo, len(tops)+len(fc.pinnedList)+len(fc.includeSet))
	for i := range tops {
		m := &tops[i]
		peerID := m.FromID
		if viewerID == m.FromID {
			peerID = m.ToID
		}
		cand[peerID] = topInfo{id: m.ID, date: m.Date}
	}
	// fetch pinned and include tops
	for _, list := range [][]int64{fc.pinnedList} {
		for _, peerID := range list {
			if _, ok := cand[peerID]; ok {
				continue
			}
			msgs, err := st.GetHistoryPage(ctx, viewerID, peerID, 0, 0, 0, 1)
			if err != nil {
				return nil, nil, nil, nil, 0, err
			}
			if len(msgs) > 0 {
				cand[peerID] = topInfo{id: msgs[0].ID, date: msgs[0].Date}
			}
		}
	}
	for peerID := range fc.includeSet {
		if _, ok := cand[peerID]; ok {
			continue
		}
		msgs, err := st.GetHistoryPage(ctx, viewerID, peerID, 0, 0, 0, 1)
		if err != nil {
			return nil, nil, nil, nil, 0, err
		}
		if len(msgs) > 0 {
			cand[peerID] = topInfo{id: msgs[0].ID, date: msgs[0].Date}
		}
	}
	unreadByPeer, err := st.UnreadByPeer(ctx, viewerID)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	allPeers := make([]int64, 0, len(cand))
	for id := range cand {
		allPeers = append(allPeers, id)
	}
	metas, err := st.DialogMetas(ctx, viewerID, allPeers)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	match := make(map[int64]bool, len(cand))
	for peerID := range cand {
		match[peerID] = fc.matches(f, peerID, metas[peerID], unreadByPeer[peerID])
	}

	pinnedMatches := make([]int64, 0, len(fc.pinnedList))
	for _, id := range fc.pinnedList {
		if _, ok := cand[id]; ok && match[id] {
			pinnedMatches = append(pinnedMatches, id)
		}
	}
	// non pinned matches newest first
	paged := make([]int64, 0, len(cand))
	for id := range cand {
		if match[id] && !fc.pinnedSet[id] {
			paged = append(paged, id)
		}
	}
	sort.Slice(paged, func(i, j int) bool {
		ci, cj := cand[paged[i]], cand[paged[j]]
		if ci.id != cj.id {
			return ci.id > cj.id
		}
		return paged[i] > paged[j]
	})
	total := len(paged)
	if !excludePinned {
		total += len(pinnedMatches)
	}

	// cursor may be a pinned dialog
	cursorPinnedIdx := -1
	if !excludePinned && offsetID > 0 {
		for i, id := range pinnedMatches {
			if cand[id].id == int64(offsetID) {
				cursorPinnedIdx = i
				break
			}
		}
	}
	if cursorPinnedIdx < 0 {
		if offsetID > 0 {
			filtered := paged[:0]
			for _, id := range paged {
				if cand[id].id < int64(offsetID) {
					filtered = append(filtered, id)
				}
			}
			paged = filtered
		} else if offsetDate > 0 {
			filtered := paged[:0]
			for _, id := range paged {
				if cand[id].date < offsetDate {
					filtered = append(filtered, id)
				}
			}
			paged = filtered
		}
	}

	ordered := make([]int64, 0, limit)
	remaining := limit
	if remaining <= 0 {
		remaining = defaultPageSize
	}
	// pinned prefix on first page or pinned cursor
	if !excludePinned && (cursorPinnedIdx >= 0 || (offsetID == 0 && offsetDate == 0)) {
		start := 0
		if cursorPinnedIdx >= 0 {
			start = cursorPinnedIdx + 1
		}
		for _, id := range pinnedMatches[start:] {
			if remaining <= 0 {
				break
			}
			ordered = append(ordered, id)
			remaining--
		}
	}
	for _, id := range paged {
		if remaining <= 0 {
			break
		}
		ordered = append(ordered, id)
		remaining--
	}

	dialogs, messages, users, err := d.dialogEntriesForPeers(ctx, st, viewerID, ordered, false)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	hashes := make([]dialogHashEntry, 0, len(dialogs))
	for i, dc := range dialogs {
		dlg, ok := dc.(*tg.Dialog)
		if !ok {
			continue
		}
		pu, ok := dlg.Peer.(*tg.PeerUser)
		if !ok {
			continue
		}
		// custom folder pin comes from filter
		pinned := fc.pinnedSet[pu.UserID]
		dlg.SetPinned(pinned)
		dialogs[i] = dlg
		hashes = append(hashes, dialogHashEntry{
			peerID: pu.UserID, topID: int64(dlg.TopMessage), unread: dlg.UnreadCount,
			readInbox: int64(dlg.ReadInboxMaxID), readOutbox: int64(dlg.ReadOutboxMaxID),
			pinned: pinned, folderID: f.ID, ttlPeriod: dialogTTLOf(dlg),
		})
	}
	return dialogs, messages, users, hashes, total, nil
}

// customFolderPinned matching pinned peers
func (d *Dispatcher) customFolderPinned(ctx context.Context, st *database.Store, viewerID int64, f *tg.DialogFilter) ([]tg.DialogClass, []tg.MessageClass, []tg.UserClass, error) {
	fc, err := d.loadCustomFilterCtx(ctx, st, viewerID, f)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(fc.pinnedList) == 0 {
		return []tg.DialogClass{}, []tg.MessageClass{}, []tg.UserClass{}, nil
	}
	metas, err := st.DialogMetas(ctx, viewerID, fc.pinnedList)
	if err != nil {
		return nil, nil, nil, err
	}
	unreadByPeer, err := st.UnreadByPeer(ctx, viewerID)
	if err != nil {
		return nil, nil, nil, err
	}
	keep := make([]int64, 0, len(fc.pinnedList))
	for _, id := range fc.pinnedList {
		if !fc.matches(f, id, metas[id], unreadByPeer[id]) {
			continue
		}
		keep = append(keep, id)
	}
	dialogs, messages, users, err := d.dialogEntriesForPeers(ctx, st, viewerID, keep, false)
	if err != nil {
		return nil, nil, nil, err
	}
	kept := make(map[int64]bool, len(keep))
	for _, id := range keep {
		kept[id] = true
	}
	out := make([]tg.DialogClass, 0, len(dialogs))
	for _, dc := range dialogs {
		dlg, ok := dc.(*tg.Dialog)
		if !ok {
			continue
		}
		if pu, ok := dlg.Peer.(*tg.PeerUser); !ok || !kept[pu.UserID] {
			continue
		}
		dlg.SetPinned(true)
		out = append(out, dlg)
	}
	return out, messages, users, nil
}

// rewrite pinned peers
func (d *Dispatcher) customFolderReorder(ctx context.Context, st *database.Store, viewerID int64, f *tg.DialogFilter, peers []tg.InputPeerClass) error {
	f.PinnedPeers = peers
	var buf bin.Buffer
	if err := f.Encode(&buf); err != nil {
		return err
	}
	if err := st.SaveDialogFilter(ctx, viewerID, f.ID, f.Title.Text, buf.Buf); err != nil {
		return err
	}
	now := int(time.Now().Unix())
	if _, err := st.RecordDialogFilterUpdate(ctx, viewerID, f.ID, buf.Buf, now); err != nil {
		return err
	}
	stored := *f
	upd := &tg.UpdateDialogFilter{ID: f.ID}
	upd.SetFilter(&stored)
	pushed := dialogFilterPush(upd)
	d.asyncPush(viewerID, func() {
		d.pushToUser(viewerID, pushed)
	})
	return nil
}
