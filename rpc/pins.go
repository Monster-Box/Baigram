package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/singleflight"

	"github.com/Monster-Box/Baigram/database"
)

const (
	pinCacheTTL     = 30 * time.Second
	pinActionPinMsg = 1
)

type pinCacheEntry struct {
	ids     map[int64]bool
	expires time.Time
}

type pinCache struct {
	mu    sync.Mutex
	items map[convKey]pinCacheEntry
	sf    singleflight.Group
}

func newPinCache() *pinCache {
	return &pinCache{items: make(map[convKey]pinCacheEntry)}
}

func (c *pinCache) get(ctx context.Context, st *database.Store, ownerID, peerID int64) (map[int64]bool, error) {
	key := convKey{user: ownerID, peer: peerID}
	c.mu.Lock()
	if e, ok := c.items[key]; ok && time.Now().Before(e.expires) {
		ids := e.ids
		c.mu.Unlock()
		return ids, nil
	}
	c.mu.Unlock()

	v, err, _ := c.sf.Do(strconv.FormatInt(ownerID, 10)+":"+strconv.FormatInt(peerID, 10), func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[key]; ok && time.Now().Before(e.expires) {
			c.mu.Unlock()
			return e.ids, nil
		}
		c.mu.Unlock()
		list, err := st.PinnedMessageIDs(ctx, ownerID, peerID)
		if err != nil {
			return nil, err
		}
		ids := make(map[int64]bool, len(list))
		for _, id := range list {
			ids[id] = true
		}
		c.mu.Lock()
		if len(c.items) >= hotCacheEntries {
			c.pruneLocked()
		}
		c.items[key] = pinCacheEntry{ids: ids, expires: time.Now().Add(pinCacheTTL)}
		c.mu.Unlock()
		return ids, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(map[int64]bool), nil
}

func (c *pinCache) invalidate(ownerID, peerID int64) {
	c.mu.Lock()
	delete(c.items, convKey{user: ownerID, peer: peerID})
	c.mu.Unlock()
}

func (c *pinCache) invalidateAll() {
	c.mu.Lock()
	c.items = make(map[convKey]pinCacheEntry)
	c.mu.Unlock()
}

func (c *pinCache) pruneLocked() {
	now := time.Now()
	for k, e := range c.items {
		if now.After(e.expires) {
			delete(c.items, k)
		}
	}
	for k := range c.items {
		if len(c.items) < hotCacheEntries {
			break
		}
		delete(c.items, k)
	}
}

func (d *Dispatcher) isPinned(ctx context.Context, st *database.Store, ownerID, peerID, msgID int64) bool {
	if d.pins == nil {
		return false
	}
	ids, err := d.pins.get(ctx, st, ownerID, peerID)
	if err != nil {
		return false
	}
	return ids[msgID]
}

func registerPinHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesUpdatePinnedMessage, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesUpdatePinnedMessageRequest)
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
			return d.pinBasicGroupMessage(ctx, st, viewerID, group, members, req)
		}
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		msgID := int64(req.ID)
		if msgID <= 0 {
			return nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		msg, err := st.GetMessageInConv(ctx, viewerID, peer.ID, msgID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if msg.ServiceAction != 0 {
			return nil, authErr(400, "MESSAGE_ID_INVALID")
		}

		// A message restricted to some of the viewer's auth keys must not turn
		// into an unrestricted pin service message; carry the same visibility
		// onto the announcement and skip it when nobody can see the message.
		msgVisibleKeys, err := st.MessageVisibleAuthKeys(ctx, viewerID, msgID)
		if err != nil {
			return nil, err
		}

		ownerPinned := d.isPinned(ctx, st, viewerID, peer.ID, msgID)
		shared := peer.ID != viewerID && !req.PmOneside
		peerPinned := false
		if shared {
			peerPinned = d.isPinned(ctx, st, peer.ID, viewerID, msgID)
		}
		if req.Unpin {
			if !ownerPinned && !peerPinned {
				return d.emptyPinUpdates(ctx, st, viewerID, peer.ID), nil
			}
		} else if ownerPinned && (!shared || peerPinned) {
			return d.emptyPinUpdates(ctx, st, viewerID, peer.ID), nil
		}

		ownerChanged := false
		peerChanged := false
		if req.Unpin {
			ownerChanged, err = st.UnpinMessage(ctx, viewerID, peer.ID, msgID)
			if err != nil {
				return nil, err
			}
			if shared {
				peerChanged, err = st.UnpinMessage(ctx, peer.ID, viewerID, msgID)
				if err != nil {
					return nil, err
				}
			}
		} else {
			ownerChanged = !ownerPinned
			if err := st.PinMessage(ctx, viewerID, peer.ID, msgID); err != nil {
				return nil, err
			}
			if shared {
				peerChanged = !peerPinned
				if err := st.PinMessage(ctx, peer.ID, viewerID, msgID); err != nil {
					return nil, err
				}
			}
		}
		d.pins.invalidate(viewerID, peer.ID)
		if shared {
			d.pins.invalidate(peer.ID, viewerID)
		}

		var svc *database.Message
		ownerPts, peerPts := 0, 0
		if !req.Unpin && shared && (ownerChanged || peerChanged) && (msgVisibleKeys == nil || len(msgVisibleKeys) > 0) {
			svc, ownerPts, peerPts, err = st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
				FromID: viewerID, ToID: peer.ID, Action: pinActionPinMsg, ReplyTo: msgID,
				Date: int(time.Now().Unix()), VisibleForAuthKeys: msgVisibleKeys,
			})
			if err != nil {
				return nil, err
			}
			d.history.invalidate(viewerID, peer.ID)
			d.history.invalidate(peer.ID, viewerID)
			d.dialogs.invalidate(viewerID)
			d.dialogs.invalidate(peer.ID)
		}

		if req.Unpin {
			if peerChanged {
				d.pushPinUpdate(ctx, st, peer.ID, viewerID, nil, 0, false, msgID)
			}
			if !ownerChanged {
				return d.emptyPinUpdates(ctx, st, viewerID, peer.ID), nil
			}
		}
		if svc != nil {
			d.pushPinUpdate(ctx, st, peer.ID, viewerID, svc, peerPts, true, msgID)
			d.pushPinUpdate(ctx, st, viewerID, peer.ID, svc, ownerPts, true, msgID)
		}
		return d.pinUpdates(ctx, st, viewerID, peer.ID, svc, ownerPts, !req.Unpin, msgID), nil
	}); err != nil {
		d.log.Warn("rpc: register updatePinnedMessage", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesUnpinAllMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesUnpinAllMessagesRequest)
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
				return nil, authErr(400, "CHAT_RESTRICTED")
			}
			if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanPinMessages) {
				return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
			}
			ids, err := st.UnpinAllMessages(ctx, group.ID, group.ID)
			if err != nil {
				return nil, err
			}
			d.pins.invalidate(group.ID, group.ID)
			if len(ids) == 0 {
				pts, _, _, err := st.GetUserState(ctx, viewerID)
				if err != nil {
					return nil, err
				}
				return &tg.MessagesAffectedHistory{Pts: pts, PtsCount: 0, Offset: 0}, nil
			}
			now := int(time.Now().Unix())
			ptsByUser, err := st.RecordBasicGroupPinnedUpdates(ctx, group.ID, ids, false, now)
			if err != nil {
				return nil, err
			}
			pinUpd := func(pts int) tg.UpdateClass {
				u := &tg.UpdatePinnedMessages{
					Peer:     &tg.PeerChat{ChatID: -group.ID},
					Messages: []int{},
					Pts:      pts,
					PtsCount: len(ids),
				}
				u.SetPinned(false)
				return u
			}
			d.pushBasicGroupUpdates(ctx, st, group, members, ptsByUser, func(uid int64, pts int) *tg.Updates {
				return d.basicGroupUpdatesFor(ctx, st, uid, group, members, pts, nil, pinUpd(pts))
			})
			pts := ptsByUser[viewerID]
			if pts == 0 {
				pts, _, _, err = st.GetUserState(ctx, viewerID)
				if err != nil {
					return nil, err
				}
			}
			return &tg.MessagesAffectedHistory{Pts: pts, PtsCount: len(ids), Offset: 0}, nil
		}
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		if _, err := st.UnpinAllMessages(ctx, viewerID, peer.ID); err != nil {
			return nil, err
		}
		d.pins.invalidate(viewerID, peer.ID)
		pts, _, _, err := st.GetUserState(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		return &tg.MessagesAffectedHistory{Pts: pts, PtsCount: 0, Offset: 0}, nil
	}); err != nil {
		d.log.Warn("rpc: register unpinAllMessages", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetMessagesRequest)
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
		ids := make([]int64, 0, len(req.ID))
		for _, v := range req.ID {
			if len(ids) >= maxPageSize {
				break
			}
			if im, ok := v.(*tg.InputMessageID); ok && im.ID > 0 {
				ids = append(ids, int64(im.ID))
			}
		}
		msgs, err := st.GetVisibleMessages(ctx, viewerID, ids)
		if err != nil {
			return nil, err
		}
		byID := make(map[int64]*database.Message, len(msgs))
		for i := range msgs {
			byID[msgs[i].ID] = &msgs[i]
		}
		messages := make([]tg.MessageClass, 0, len(ids))
		seen := map[int64]bool{viewerID: true}
		users := make([]tg.UserClass, 0, 2)
		if me, err := st.GetUserByID(ctx, viewerID); err == nil {
			users = append(users, d.userTLFor(ctx, st, me, viewerID))
		}
		uids := make([]int64, 0, len(msgs)*2)
		for i := range msgs {
			uids = append(uids, msgs[i].FromID, msgs[i].ToID)
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, uids...)
		chats := make([]tg.ChatClass, 0)
		seenGroups := map[int64]bool{}
		for _, id := range ids {
			msg := byID[id]
			if msg == nil {
				messages = append(messages, &tg.MessageEmpty{ID: int(id)})
				continue
			}
			messages = append(messages, d.messageTL(ctx, st, msg, viewerID))
			if msg.ToID <= database.BasicGroupIDStart && msg.ToID > -1000000000000 && !seenGroups[msg.ToID] {
				seenGroups[msg.ToID] = true
				if group, err := st.GetBasicGroupViewer(ctx, viewerID, msg.ToID); err == nil && basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
					chats = append(chats, basicGroupChatTL(group, viewerID, group.MemberCount, group.ViewerRole))
				}
			}
			for _, uid := range []int64{msg.FromID, msg.ToID} {
				if seen[uid] {
					continue
				}
				seen[uid] = true
				if u, err := st.GetUserByID(ctx, uid); err == nil {
					users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
				}
			}
		}
		users = d.appendReplyUsers(ctx, st, users, viewerID, collectReplyInfos(msgs)...)
		users = d.appendForwardUsers(ctx, st, users, viewerID, msgs...)
		users = d.appendContactUsers(ctx, st, users, viewerID, msgs...)
		return &tg.MessagesMessages{Messages: messages, Chats: chats, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register getMessages", "err", err)
	}
}

func resolveUserPeer(ctx context.Context, st *database.Store, v tg.InputPeerClass, self int64) (*database.User, error) {
	u, err := resolvePeerUser(ctx, st, v, self)
	if err == nil {
		return u, nil
	}
	var rpcErr *tgerr.Error
	if errors.As(err, &rpcErr) && rpcErr.Code == 400 {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	return nil, err
}

func pinnedUpdate(peerID int64, pinned bool, msgID int64) *tg.UpdatePinnedMessages {
	upd := &tg.UpdatePinnedMessages{
		Peer:     &tg.PeerUser{UserID: peerID},
		Messages: []int{int(msgID)},
	}
	upd.SetPinned(pinned)
	return upd
}

func (d *Dispatcher) pinUsers(ctx context.Context, st *database.Store, viewerID, peerID int64) []tg.UserClass {
	users := make([]tg.UserClass, 0, 2)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
	}
	if peerID != viewerID {
		if peer, err := st.GetUserByID(ctx, peerID); err == nil {
			aliases := d.contactAliasMapFor(ctx, st, viewerID, peerID)
			users = append(users, d.userTLFor(ctx, st, contactDisplay(peer, aliases), viewerID))
		}
	}
	return users
}

func (d *Dispatcher) emptyPinUpdates(ctx context.Context, st *database.Store, viewerID, peerID int64) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   d.pinUsers(ctx, st, viewerID, peerID),
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func (d *Dispatcher) pinUpdates(ctx context.Context, st *database.Store, viewerID, peerID int64, svc *database.Message, pts int, pinned bool, msgID int64) *tg.Updates {
	updates := make([]tg.UpdateClass, 0, 2)
	if svc != nil {
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, svc, viewerID),
			Pts:      pts,
			PtsCount: 1,
		})
	}
	updates = append(updates, pinnedUpdate(peerID, pinned, msgID))
	return &tg.Updates{
		Updates: updates,
		Users:   d.pinUsers(ctx, st, viewerID, peerID),
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func (d *Dispatcher) pushPinUpdate(ctx context.Context, st *database.Store, targetID, fromID int64, svc *database.Message, pts int, pinned bool, msgID int64) {
	d.asyncPush(targetID, func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		updates := make([]tg.UpdateClass, 0, 2)
		if svc != nil {
			updates = append(updates, &tg.UpdateNewMessage{
				Message:  d.messageTL(ctx, st, svc, targetID),
				Pts:      pts,
				PtsCount: 1,
			})
		}
		updates = append(updates, pinnedUpdate(fromID, pinned, msgID))
		aliases := d.contactAliasMapFor(ctx, st, targetID, fromID, targetID)
		users := make([]tg.UserClass, 0, 2)
		if from, err := st.GetUserByID(ctx, fromID); err == nil {
			users = append(users, d.userTLFor(ctx, st, contactDisplay(from, aliases), targetID))
		}
		if to, err := st.GetUserByID(ctx, targetID); err == nil {
			users = append(users, d.userTLFor(ctx, st, contactDisplay(to, aliases), targetID))
		}
		// Pin updates about msgID must only reach devices that can see it;
		// pushMessageUpdateToUser fails closed when visibility is unknown.
		d.pushMessageUpdateToUser(ctx, st, targetID, msgID, &tg.Updates{
			Updates: updates,
			Users:   users,
			Chats:   []tg.ChatClass{},
			Date:    int(time.Now().Unix()),
			Seq:     0,
		})
	})
}
