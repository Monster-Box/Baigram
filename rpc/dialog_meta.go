package rpc

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// tlUserID user id from TL user
func tlUserID(u tg.UserClass) (int64, bool) {
	if tu, ok := u.(*tg.User); ok {
		return tu.ID, true
	}
	return 0, false
}

// drop duplicate TL users
func dedupeUsers(users []tg.UserClass) []tg.UserClass {
	out := make([]tg.UserClass, 0, len(users))
	seen := make(map[int64]bool, len(users))
	for _, u := range users {
		if id, ok := tlUserID(u); ok {
			if seen[id] {
				continue
			}
			seen[id] = true
		}
		out = append(out, u)
	}
	return out
}

// actor and peers as TL users
func (d *Dispatcher) dialogUsers(ctx context.Context, st *database.Store, viewerID int64, peerIDs ...int64) []tg.UserClass {
	users := make([]tg.UserClass, 0, len(peerIDs)+1)
	seen := make(map[int64]bool, len(peerIDs)+1)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
		seen[viewerID] = true
	}
	for _, id := range peerIDs {
		if seen[id] {
			continue
		}
		seen[id] = true
		u, err := st.GetUserByID(ctx, id)
		if err != nil {
			continue
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, id)
		users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
	}
	return users
}

func (d *Dispatcher) emptyDialogUpdates(ctx context.Context, st *database.Store, viewerID int64, peerIDs ...int64) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   d.dialogUsers(ctx, st, viewerID, peerIDs...),
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

// dialog and message entries for peers
func (d *Dispatcher) dialogEntriesForPeers(ctx context.Context, st *database.Store, viewerID int64, peerIDs []int64, applyPinned bool) ([]tg.DialogClass, []tg.MessageClass, []tg.UserClass, error) {
	metas, err := st.DialogMetas(ctx, viewerID, peerIDs)
	// written by @showurl
	if err != nil {
		return nil, nil, nil, err
	}
	ttls, err := st.ChatHistoryTTLs(ctx, viewerID, peerIDs)
	if err != nil {
		return nil, nil, nil, err
	}
	aliases := d.contactAliasMapFor(ctx, st, viewerID, peerIDs...)
	dialogs := make([]tg.DialogClass, 0, len(peerIDs))
	messages := make([]tg.MessageClass, 0, len(peerIDs))
	topMessages := make([]database.Message, 0, len(peerIDs))
	replies := make([]database.ReplyInfo, 0, len(peerIDs))
	users := make([]tg.UserClass, 0, len(peerIDs)+1)
	seen := make(map[int64]bool, len(peerIDs)+2)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
		seen[viewerID] = true
	}
	for _, peerID := range peerIDs {
		if isBasicGroupPeerID(peerID) {
			// Group dialogs are projected by getDialogs; dialog_meta pinning
			// is only supported for private peers.
			continue
		}
		msgs, err := st.GetHistoryPage(ctx, viewerID, peerID, 0, 0, 0, 1)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(msgs) == 0 {
			continue
		}
		msg := &msgs[0]
		inbox, outbox, err := st.ReadState(ctx, viewerID, peerID)
		if err != nil {
			return nil, nil, nil, err
		}
		unread, err := st.UnreadCount(ctx, viewerID, peerID, inbox)
		if err != nil {
			return nil, nil, nil, err
		}
		meta := metas[peerID]
		dlg := &tg.Dialog{
			Peer:            &tg.PeerUser{UserID: peerID},
			TopMessage:      int(msg.ID),
			ReadInboxMaxID:  int(inbox),
			ReadOutboxMaxID: int(outbox),
			UnreadCount:     unread,
			NotifySettings:  tg.PeerNotifySettings{},
		}
		if applyPinned && meta.Pinned {
			dlg.SetPinned(true)
		}
		// FolderID always reported
		if meta.FolderID != 0 {
			dlg.SetFolderID(meta.FolderID)
		}
		// written by @showurl
		if ttl := dialogTTL(ttls, peerID); ttl > 0 {
			dlg.SetTTLPeriod(ttl)
		}
		dialogs = append(dialogs, dlg)
		messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
		topMessages = append(topMessages, *msg)
		if !msg.Reply.Empty() {
			replies = append(replies, msg.Reply)
		}
		if !seen[peerID] {
			seen[peerID] = true
			u, err := st.GetUserByID(ctx, peerID)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, nil, nil, err
			}
			users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
		}
	}
	users = d.appendReplyUsers(ctx, st, users, viewerID, replies...)
	users = d.appendForwardUsers(ctx, st, users, viewerID, topMessages...)
	users = d.appendContactUsers(ctx, st, users, viewerID, topMessages...)
	return dialogs, messages, users, nil
}

const (
	maxDialogInputPeers       = 100
	pinnedDialogsLimitMain    = 5
	pinnedDialogsLimitArchive = 100
)

func pinnedDialogsLimit(folderID int) int {
	if folderID == database.FolderArchive {
		return pinnedDialogsLimitArchive
	}
	return pinnedDialogsLimitMain
}

// dialogFolder entry for main list
func (d *Dispatcher) archiveFolderDialog(ctx context.Context, st *database.Store, viewerID int64) (*tg.DialogFolder, []tg.MessageClass, []tg.UserClass, error) {
	tops, err := st.GetDialogsPageFiltered(ctx, viewerID, database.DialogListFilter{
		FolderID: database.FolderArchive, Limit: 1,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if len(tops) == 0 {
		return nil, nil, nil, nil
	}
	msg := &tops[0]
	archPeer := msg.FromID
	if viewerID == msg.FromID {
		archPeer = msg.ToID
	}
	adialogs, amessages, ausers, err := d.dialogEntriesForPeers(ctx, st, viewerID, []int64{archPeer}, true)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(adialogs) == 0 || len(amessages) == 0 {
		return nil, nil, nil, nil
	}
	unreadPeers, unreadMessages, err := st.CountArchiveUnread(ctx, viewerID)
	if err != nil {
		return nil, nil, nil, err
	}
	pinned, err := st.GetArchivePinned(ctx, viewerID)
	if err != nil {
		return nil, nil, nil, err
	}
	folderDialog := &tg.DialogFolder{
		Folder:                     tg.Folder{ID: database.FolderArchive, Title: "Archived Chats"},
		Peer:                       &tg.PeerUser{UserID: archPeer},
		TopMessage:                 int(msg.ID),
		UnreadUnmutedPeersCount:    unreadPeers,
		UnreadUnmutedMessagesCount: unreadMessages,
	}
	if pinned {
		folderDialog.SetPinned(true)
	}
	return folderDialog, amessages[:1], ausers, nil
}

func registerDialogMetaHandlers(d *Dispatcher) {
	// toggleDialogPin
	if err := d.table.Add(layerx.SymMessagesToggleDialogPin, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesToggleDialogPinRequest)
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
		// pin archive row
		if folderPeer, ok := req.Peer.(*tg.InputDialogPeerFolder); ok {
			if folderPeer.FolderID != database.FolderArchive {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			now := int(time.Now().Unix())
			changed, err := st.SetArchivePinned(ctx, viewerID, req.Pinned, now)
			if err != nil {
				return nil, err
			}
			if changed {
				d.dialogs.invalidate(viewerID)
				upd := &tg.UpdateDialogPinned{Peer: &tg.DialogPeerFolder{FolderID: database.FolderArchive}}
				upd.SetPinned(req.Pinned)
				pushed := &tg.Updates{
					Updates: []tg.UpdateClass{upd},
					Chats:   []tg.ChatClass{},
					Date:    now,
					Seq:     0,
				}
				d.asyncPush(viewerID, func() {
					d.pushToUser(viewerID, pushed)
				})
			}
			return &tg.BoolTrue{}, nil
		}
		dp, ok := req.Peer.(*tg.InputDialogPeer)
		if !ok {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		peer, err := resolveUserPeer(ctx, st, dp.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		exists, err := st.DialogExists(ctx, viewerID, peer.ID)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if req.Pinned {
			cur, err := st.GetDialogMeta(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			if !cur.Pinned {
				pinnedIDs, err := st.PinnedDialogIDs(ctx, viewerID, cur.FolderID)
				if err != nil {
					return nil, err
				}
				if len(pinnedIDs) >= pinnedDialogsLimit(cur.FolderID) {
					return nil, authErr(400, "PINNED_DIALOGS_TOO_MUCH")
				}
			}
		}
		now := int(time.Now().Unix())
		meta, _, changed, err := st.SetDialogPinned(ctx, viewerID, peer.ID, req.Pinned, now)
		if errors.Is(err, database.ErrDialogNotFound) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if changed {
			d.dialogs.invalidate(viewerID)
			upd := &tg.UpdateDialogPinned{Peer: &tg.DialogPeer{Peer: &tg.PeerUser{UserID: peer.ID}}}
			upd.SetPinned(req.Pinned)
			if meta.FolderID != 0 {
				upd.SetFolderID(meta.FolderID)
			}
			d.asyncPush(viewerID, func() {
				pushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				d.pushToUser(viewerID, &tg.Updates{
					Updates: []tg.UpdateClass{upd},
					Users:   d.dialogUsers(pushCtx, st, viewerID, peer.ID),
					Chats:   []tg.ChatClass{},
					Date:    now,
					Seq:     0,
				})
			})
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register toggleDialogPin", "err", err)
	}

	// getPinnedDialogs
	if err := d.table.Add(layerx.SymMessagesGetPinnedDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetPinnedDialogsRequest)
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
		folderID := req.FolderID
		if folderID != database.FolderMain && folderID != database.FolderArchive {
			exists, ferr := st.DialogFilterExists(ctx, viewerID, folderID)
			if ferr != nil {
				return nil, ferr
			}
			if !exists {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			filter, ok, err := d.loadCustomFilter(ctx, st, viewerID, folderID)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			dialogs, messages, users, err := d.customFolderPinned(ctx, st, viewerID, filter)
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
			return &tg.MessagesPeerDialogs{
				Dialogs: dialogs, Messages: messages,
				Chats: []tg.ChatClass{}, Users: users,
				State: tg.UpdatesState{Pts: pts, Seq: 0, Date: date},
			}, nil
		}
		ids, err := st.PinnedDialogIDs(ctx, viewerID, folderID)
		if err != nil {
			return nil, err
		}
		dialogs, messages, users, err := d.dialogEntriesForPeers(ctx, st, viewerID, ids, true)
		if err != nil {
			return nil, err
		}
		if folderID == database.FolderMain {
			// archive folder row when pinned
			folderDialog, fmessages, fusers, err := d.archiveFolderDialog(ctx, st, viewerID)
			if err != nil {
				return nil, err
			}
			if folderDialog != nil && folderDialog.Pinned {
				dialogs = append([]tg.DialogClass{folderDialog}, dialogs...)
				messages = append(fmessages, messages...)
				users = dedupeUsers(append(fusers, users...))
			}
		}
		pts, _, date, err := st.GetUserState(ctx, viewerID)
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
			State:    tg.UpdatesState{Pts: pts, Seq: 0, Date: date},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getPinnedDialogs", "err", err)
	}

	// editPeerFolders
	if err := d.table.Add(layerx.SymFoldersEditPeerFolders, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.FoldersEditPeerFoldersRequest)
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
		if len(req.FolderPeers) > maxDialogInputPeers {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		order := make([]int64, 0, len(req.FolderPeers))
		want := make(map[int64]int, len(req.FolderPeers))
		for _, fp := range req.FolderPeers {
			if fp.FolderID != database.FolderMain && fp.FolderID != database.FolderArchive {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			peer, err := resolveUserPeer(ctx, st, fp.Peer, viewerID)
			if err != nil {
				return nil, err
			}
			// first wins
			if _, ok := want[peer.ID]; ok {
				continue
			}
			order = append(order, peer.ID)
			want[peer.ID] = fp.FolderID
		}
		in := make([]database.DialogPeerUpdate, 0, len(order))
		for _, id := range order {
			in = append(in, database.DialogPeerUpdate{PeerID: id, FolderID: want[id]})
		}
		now := int(time.Now().Unix())
		pts, changed, err := st.SetPeerFolders(ctx, viewerID, in, now)
		if errors.Is(err, database.ErrDialogNotFound) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if len(changed) == 0 {
			return d.emptyDialogUpdates(ctx, st, viewerID, order...), nil
		}
		d.dialogs.invalidate(viewerID)
		folderPeers := make([]tg.FolderPeer, 0, len(changed))
		changedIDs := make([]int64, 0, len(changed))
		for _, c := range changed {
			folderPeers = append(folderPeers, tg.FolderPeer{
				Peer:     &tg.PeerUser{UserID: c.PeerID},
				FolderID: c.FolderID,
			})
			changedIDs = append(changedIDs, c.PeerID)
		}
		buildUpdates := func() *tg.Updates {
			return &tg.Updates{
				Updates: []tg.UpdateClass{&tg.UpdateFolderPeers{
					FolderPeers: folderPeers,
					Pts:         pts,
					PtsCount:    1,
				}},
				Users: d.dialogUsers(ctx, st, viewerID, changedIDs...),
				Chats: []tg.ChatClass{},
				Date:  now,
				Seq:   0,
			}
		}
		out := buildUpdates()
		pushed := buildUpdates()
		d.asyncPush(viewerID, func() {
			d.pushToUser(viewerID, pushed)
		})
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register editPeerFolders", "err", err)
	}

	// reorderPinnedDialogs
	if err := d.table.Add(layerx.SymMessagesReorderPinnedDialogs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesReorderPinnedDialogsRequest)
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
		if req.FolderID != database.FolderMain && req.FolderID != database.FolderArchive {
			exists, ferr := st.DialogFilterExists(ctx, viewerID, req.FolderID)
			if ferr != nil {
				return nil, ferr
			}
			if !exists {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			filter, ok, err := d.loadCustomFilter(ctx, st, viewerID, req.FolderID)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, authErr(400, "FOLDER_ID_INVALID")
			}
			if len(req.Order) > customFolderPinnedLimit {
				return nil, authErr(400, "PINNED_DIALOGS_TOO_MUCH")
			}
			seen := make(map[int64]bool, len(req.Order))
			orderPeers := make([]tg.InputPeerClass, 0, len(req.Order))
			for _, p := range req.Order {
				dp, ok := p.(*tg.InputDialogPeer)
				if !ok {
					return nil, authErr(400, "PEER_ID_INVALID")
				}
				peer, err := resolveUserPeer(ctx, st, dp.Peer, viewerID)
				if err != nil {
					return nil, err
				}
				if seen[peer.ID] {
					return nil, authErr(400, "PEER_ID_INVALID")
				}
				exists, err := st.DialogExists(ctx, viewerID, peer.ID)
				if err != nil {
					return nil, err
				}
				if !exists {
					return nil, authErr(400, "PEER_ID_INVALID")
				}
				seen[peer.ID] = true
				orderPeers = append(orderPeers, &tg.InputPeerUser{UserID: peer.ID, AccessHash: peer.AccessHash})
			}
			final := make([]tg.InputPeerClass, 0, len(orderPeers)+len(filter.PinnedPeers))
			final = append(final, orderPeers...)
			if !req.Force {
				// keep unlisted pins
				for _, old := range filter.PinnedPeers {
					switch v := old.(type) {
					case *tg.InputPeerUser:
						if seen[v.UserID] {
							continue
						}
						seen[v.UserID] = true
					case *tg.InputPeerSelf:
						if seen[viewerID] {
							continue
						}
						seen[viewerID] = true
					}
					final = append(final, old)
				}
			}
			if len(final) > customFolderPinnedLimit {
				return nil, authErr(400, "PINNED_DIALOGS_TOO_MUCH")
			}
			// no change no write
			_, oldIDs := filterPeerIDs(filter.PinnedPeers, viewerID)
			newIDs := make([]int64, 0, len(final))
			for _, p := range final {
				switch v := p.(type) {
				case *tg.InputPeerUser:
					newIDs = append(newIDs, v.UserID)
				case *tg.InputPeerSelf:
					newIDs = append(newIDs, viewerID)
				}
			}
			if len(oldIDs) == len(newIDs) {
				same := true
				for i := range oldIDs {
					if oldIDs[i] != newIDs[i] {
						same = false
						break
					}
				}
				if same {
					return &tg.BoolTrue{}, nil
				}
			}
			if err := d.customFolderReorder(ctx, st, viewerID, filter, final); err != nil {
				return nil, err
			}
			return &tg.BoolTrue{}, nil
		}
		if len(req.Order) > pinnedDialogsLimit(req.FolderID) {
			return nil, authErr(400, "PINNED_DIALOGS_TOO_MUCH")
		}
		order := make([]int64, 0, len(req.Order))
		seen := make(map[int64]bool, len(req.Order))
		for _, p := range req.Order {
			dp, ok := p.(*tg.InputDialogPeer)
			if !ok {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			peer, err := resolveUserPeer(ctx, st, dp.Peer, viewerID)
			if err != nil {
				return nil, err
			}
			if seen[peer.ID] {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			seen[peer.ID] = true
			exists, err := st.DialogExists(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			if !exists {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			meta, err := st.GetDialogMeta(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			if meta.FolderID != req.FolderID {
				return nil, authErr(400, "PEER_ID_INVALID")
			}
			order = append(order, peer.ID)
		}
		if !req.Force {
			// check pin limit
			curPinned, err := st.PinnedDialogIDs(ctx, viewerID, req.FolderID)
			if err != nil {
				return nil, err
			}
			cur := make(map[int64]bool, len(curPinned))
			for _, id := range curPinned {
				cur[id] = true
			}
			newPins := 0
			for _, id := range order {
				if !cur[id] {
					newPins++
				}
			}
			if len(curPinned)+newPins > pinnedDialogsLimit(req.FolderID) {
				return nil, authErr(400, "PINNED_DIALOGS_TOO_MUCH")
			}
		}
		now := int(time.Now().Unix())
		_, changed, err := st.ReorderDialogPins(ctx, viewerID, req.FolderID, order, req.Force, now)
		if err != nil {
			return nil, err
		}
		if changed {
			d.dialogs.invalidate(viewerID)
			dpOrder := make([]tg.DialogPeerClass, 0, len(order))
			for _, id := range order {
				dpOrder = append(dpOrder, &tg.DialogPeer{Peer: &tg.PeerUser{UserID: id}})
			}
			upd := &tg.UpdatePinnedDialogs{Order: dpOrder}
			if req.FolderID != database.FolderMain {
				upd.SetFolderID(req.FolderID)
			}
			pushed := &tg.Updates{
				Updates: []tg.UpdateClass{upd},
				Chats:   []tg.ChatClass{},
				Date:    now,
				Seq:     0,
			}
			d.asyncPush(viewerID, func() {
				d.pushToUser(viewerID, pushed)
			})
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register reorderPinnedDialogs", "err", err)
	}
}
