package rpc

// written by @showurl

import (
	"context"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	// minHistoryTTLSeconds is the smallest positive TTL clients can set; a
	// shorter period would let one participant wipe the other's messages almost
	// instantly.
	minHistoryTTLSeconds = 24 * 3600
	// maxHistoryTTLSeconds caps messages.setHistoryTTL / setDefaultHistoryTTL.
	maxHistoryTTLSeconds = 366 * 24 * 3600
	// expiredMessageBatch bounds one ExpireMessages query.
	expiredMessageBatch = 500
	// expiredMessageMaxBatches bounds work done by one sweep call.
	expiredMessageMaxBatches = 8
	// expiry sweep idle polling bounds.
	expirySweepBaseInterval         = time.Second
	expirySweepMaxIdle              = 5 * time.Second
	expirySweepTimeout              = 10 * time.Second
	expiryVisibilityCleanupInterval = time.Minute
)

func validHistoryTTLPeriod(period int) bool {
	return period == 0 || (period >= minHistoryTTLSeconds && period <= maxHistoryTTLSeconds)
}

func (d *Dispatcher) pushUpdatesExceptCurrent(ctx context.Context, userID int64, upd *tg.Updates) int {
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" && meta.sessionID != 0 && d.sessionPushExcept != nil {
		return d.sessionPushExcept(userID, meta.authKeyHex, meta.sessionID, upd)
	}
	return d.pushToUser(userID, upd)
}

func ttlUpdate(peerID int64, period int) *tg.UpdatePeerHistoryTTL {
	return ttlUpdateForPeer(&tg.PeerUser{UserID: peerID}, period)
}

func ttlUpdateForPeer(peer tg.PeerClass, period int) *tg.UpdatePeerHistoryTTL {
	upd := &tg.UpdatePeerHistoryTTL{Peer: peer}
	if period > 0 {
		upd.SetTTLPeriod(period)
	}
	return upd
}

// basicGroupTTLUpdates builds the update batch one basic group member receives
// after the shared auto-delete period changes.
func (d *Dispatcher) basicGroupTTLUpdates(ctx context.Context, st *database.Store, viewerID int64, group *database.BasicGroup, members []database.BasicGroupMember, period, date int, svc *database.Message, svcPts int) *tg.Updates {
	updates := []tg.UpdateClass{ttlUpdateForPeer(&tg.PeerChat{ChatID: -group.ID}, period)}
	users := []tg.UserClass{}
	if svc != nil {
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, svc, viewerID),
			Pts:      svcPts,
			PtsCount: 1,
		})
		if user, err := st.GetUserByID(ctx, svc.FromID); err == nil && user != nil {
			users = append(users, d.userTLFor(ctx, st, user, viewerID))
		}
	}
	return &tg.Updates{
		Updates: updates,
		Users:   users,
		Chats:   []tg.ChatClass{basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))},
		Date:    date,
		Seq:     0,
	}
}

// builds the updates for the rpc response
func (d *Dispatcher) ttlUpdatesFor(ctx context.Context, st *database.Store, viewerID, peerID int64, period, date int, svc *database.Message, svcPts int) *tg.Updates {
	updates := []tg.UpdateClass{ttlUpdate(peerID, period)}
	users := []tg.UserClass{}
	if svc != nil {
		updates = append(updates, &tg.UpdateNewMessage{
			Message:  d.messageTL(ctx, st, svc, viewerID),
			Pts:      svcPts,
			PtsCount: 1,
		})
		users = d.dialogUsers(ctx, st, viewerID, peerID)
	}
	return &tg.Updates{
		Updates: updates,
		Users:   users,
		Chats:   []tg.ChatClass{},
		Date:    date,
		Seq:     0,
	}
}

func registerHistoryTTLHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesSetHistoryTTL, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSetHistoryTTLRequest)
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
		if !validHistoryTTLPeriod(req.Period) {
			return nil, authErr(400, tg.ErrTTLPeriodInvalid)
		}
		group, members, err := resolveBasicGroup(ctx, st, viewerID, req.Peer)
		if err != nil {
			return nil, err
		}
		if group != nil {
			if !basicGroupMemberCan(group, members, viewerID, database.BasicGroupBanChangeInfo) {
				return nil, authErr(403, tg.ErrChatAdminRequired)
			}
			now := int(time.Now().Unix())
			changed, svc, pts, err := st.SetBasicGroupHistoryTTLWithService(ctx, viewerID, group.ID,
				req.Period, int(layerx.SymMessageActionSetMessagesTTL), now)
			if err != nil {
				return nil, basicGroupError(err)
			}
			if !changed {
				return nil, authErr(400, tg.ErrChatNotModified)
			}
			if updated, uerr := st.GetBasicGroupViewer(ctx, viewerID, group.ID); uerr == nil && updated != nil {
				group = updated
			} else {
				group.Version++
				group.TTLPeriod = req.Period
			}
			for uid := range pts {
				d.history.invalidate(uid, group.ID)
				d.dialogs.invalidate(uid)
			}
			actorPts := pts[viewerID]
			out := d.basicGroupTTLUpdates(ctx, st, viewerID, group, members, req.Period, now, svc, actorPts)
			d.pushUpdatesExceptCurrent(ctx, viewerID, out)
			for uid, memberPts := range pts {
				if uid == viewerID {
					continue
				}
				uid, memberPts := uid, memberPts
				d.asyncPush(uid, func() {
					pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancel()
					d.pushToUser(uid, d.basicGroupTTLUpdates(pctx, st, uid, group, members, req.Period, now, svc, memberPts))
				})
			}
			return out, nil
		}
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		if peer.ID == OfficialUserID && req.Period > 0 {
			return nil, authErr(400, tg.ErrPeerIDInvalid)
		}
		if peer.ID != viewerID {
			// Only existing chats (contact or any exchanged message) may have
			// their auto-delete setting changed; this prevents writing TTL rows
			// and pushing service messages into strangers' accounts.
			contact, err := st.IsContact(ctx, viewerID, peer.ID)
			if err != nil {
				return nil, err
			}
			if !contact {
				exists, err := st.ConversationExists(ctx, viewerID, peer.ID)
				if err != nil {
					return nil, err
				}
				if !exists {
					return nil, authErr(400, tg.ErrPeerIDInvalid)
				}
			}
		}
		now := int(time.Now().Unix())
		changed, svc, svcFromPts, svcToPts, err := st.SetChatHistoryTTLWithService(ctx,
			viewerID, peer.ID, req.Period, int(layerx.SymMessageActionSetMessagesTTL), now)
		if err != nil {
			if errors.Is(err, database.ErrOfficialHistoryTTLForbidden) {
				return nil, authErr(400, tg.ErrPeerIDInvalid)
			}
			return nil, err
		}
		if !changed {
			return nil, authErr(400, tg.ErrChatNotModified)
		}
		d.history.invalidate(viewerID, peer.ID)
		d.history.invalidate(peer.ID, viewerID)
		d.dialogs.invalidate(viewerID)
		d.dialogs.invalidate(peer.ID)
		out := d.ttlUpdatesFor(ctx, st, viewerID, peer.ID, req.Period, now, svc, svcFromPts)
		d.pushUpdatesExceptCurrent(ctx, viewerID, out)
		if peer.ID != viewerID {
			d.pushToUserAsync(peer.ID, d.ttlUpdatesFor(ctx, st, peer.ID, viewerID, req.Period, now, svc, svcToPts))
		}
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register setHistoryTTL", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSetDefaultHistoryTTL, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesSetDefaultHistoryTTLRequest)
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
		if !validHistoryTTLPeriod(req.Period) {
			return nil, authErr(400, tg.ErrTTLPeriodInvalid)
		}
		if err := st.SetDefaultHistoryTTL(ctx, viewerID, req.Period); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register setDefaultHistoryTTL", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesGetDefaultHistoryTTL, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		period, err := st.DefaultHistoryTTL(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		return &tg.DefaultHistoryTTL{Period: period}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDefaultHistoryTTL", "err", err)
	}
}

// ente
func (d *Dispatcher) SweepExpiredMessages(ctx context.Context) (int, error) {
	st, err := authStore(d)
	if err != nil {
		return 0, err
	}
	now := int(time.Now().Unix())
	total := 0
	for batch := 0; batch < expiredMessageMaxBatches; batch++ {
		res, err := st.ExpireMessages(ctx, now, expiredMessageBatch)
		sweepErr := err
		if res == nil {
			return total, err
		}
		if len(res.Deleted) == 0 {
			return total, err
		}
		total += len(res.Deleted)
		for _, pair := range res.Pairs {
			d.history.invalidate(pair[0], pair[1])
			d.history.invalidate(pair[1], pair[0])
			d.dialogs.invalidate(pair[0])
			d.dialogs.invalidate(pair[1])
			d.pins.invalidate(pair[0], pair[1])
			d.pins.invalidate(pair[1], pair[0])
		}
		for _, del := range res.Deletions {
			d.pushDeleteUpdatesToUser(ctx, st, del.UserID, []int{int(del.MsgID)}, del.Pts, now)
		}
		for _, corr := range res.ReadCorrections {
			d.pushReadInboxUpdateToUser(ctx, st, corr.UserID, corr.PeerID, int64(corr.MaxID), corr.Pts, now)
		}
		if sweepErr != nil {
			return total, sweepErr
		}
		if res.Candidates < expiredMessageBatch {
			break
		}
	}
	return total, nil
}

// exptimes
func (d *Dispatcher) RunExpiredMessageSweeper(ctx context.Context) {
	backoff := expirySweepBaseInterval
	timer := time.NewTimer(0)
	defer timer.Stop()
	lastVisibilityCleanup := time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		sweepCtx, cancel := context.WithTimeout(ctx, expirySweepTimeout)
		n, err := d.SweepExpiredMessages(sweepCtx)
		if err == nil && time.Since(lastVisibilityCleanup) >= expiryVisibilityCleanupInterval {
			if st, serr := authStore(d); serr == nil {
				if _, cerr := st.CleanupOrphanMessageVisibility(sweepCtx, 500); cerr != nil {
					d.log.Warn("rpc: cleanup orphan message visibility", "err", cerr)
				} else {
					lastVisibilityCleanup = time.Now()
				}
			}
		}
		cancel()
		if err != nil {
			d.log.Warn("rpc: expire messages", "err", err)
		}
		if n > 0 {
			backoff = expirySweepBaseInterval
			timer.Reset(0)
			continue
		}
		timer.Reset(backoff)
		if backoff < expirySweepMaxIdle {
			backoff *= 2
			if backoff > expirySweepMaxIdle {
				backoff = expirySweepMaxIdle
			}
		}
	}
}

// dialogTTL returns the chat auto-delete period to expose on tg.Dialog.
func dialogTTL(ttls map[int64]int, peerID int64) int {
	if ttls == nil {
		return 0
	}
	return ttls[peerID]
}

func dialogTTLOf(dlg *tg.Dialog) int {
	if dlg == nil {
		return 0
	}
	if v, ok := dlg.GetTTLPeriod(); ok {
		return v
	}
	return 0
}
