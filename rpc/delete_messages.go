package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func registerDeleteMessagesHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesDeleteMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesDeleteMessagesRequest)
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
		if len(req.ID) == 0 {
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil
		}
		for _, id := range req.ID {
			if id <= 0 {
				return nil, authErr(400, "MSG_ID_INVALID")
			}
		}
		ids := make([]int64, 0, len(req.ID))
		for _, id := range req.ID {
			ids = append(ids, int64(id))
		}
		now := int(time.Now().Unix())
		groupRes, groupDeleted, groupIDs, err := d.deleteBasicGroupMessages(ctx, st, viewerID, ids, now)
		if err != nil {
			return nil, err
		}
		if len(groupDeleted) == len(ids) && len(groupDeleted) > 0 {
			return groupRes, nil
		}
		// Group messages (deleted or rejected by group authorization) must
		// never fall through to the private delete path.
		handledGroup := make(map[int64]bool, len(groupIDs))
		for _, id := range groupIDs {
			handledGroup[id] = true
		}
		privateIDs := make([]int64, 0, len(ids)-len(groupDeleted))
		for _, id := range ids {
			if !handledGroup[id] {
				privateIDs = append(privateIDs, id)
			}
		}
		if len(privateIDs) == 0 {
			if groupRes != nil {
				return groupRes, nil
			}
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil
		}
		res, err := st.DeleteMessagesTx(ctx, viewerID, privateIDs, req.Revoke, now)
		if err != nil {
			return nil, err
		}
		if len(res.Deleted) == 0 {
			if groupRes != nil {
				return groupRes, nil
			}
			pts, _, _, _ := st.GetUserState(ctx, viewerID)
			return &tg.MessagesAffectedMessages{Pts: pts, PtsCount: 0}, nil
		}
		deletedIDs := make([]int, 0, len(res.Deleted))
		for _, id := range res.Deleted {
			deletedIDs = append(deletedIDs, int(id))
		}
		actorDeletePts := res.DeletePts[viewerID]
		if actorDeletePts == 0 {
			actorDeletePts = res.LastPts[viewerID]
		}
		actorCorrections := 0
		for _, c := range res.ReadCorrections {
			if c.UserID == viewerID {
				actorCorrections++
			}
		}
		actorFinalPts := res.LastPts[viewerID]
		sentToActor := d.pushDeleteUpdatesToUser(ctx, st, viewerID, deletedIDs, actorDeletePts, now)
		for _, p := range res.Peers {
			d.history.invalidate(viewerID, p)
			d.history.invalidate(p, viewerID)
			d.dialogs.invalidate(p)
			if req.Revoke {
				pts, ok := res.DeletePts[p]
				if !ok {
					pts = res.LastPts[p]
				}
				if pts > 0 {
					sentToPeer := d.pushDeleteUpdatesToUser(ctx, st, p, deletedIDs, pts, now)
					d.log.Debug("rpc: deleteMessages peer push", "viewer", viewerID, "peer", p, "pts", pts, "sessions", sentToPeer)
				}
			}
		}
		for _, c := range res.ReadCorrections {
			d.history.invalidate(c.UserID, c.PeerID)
			d.history.invalidate(c.PeerID, c.UserID)
			d.dialogs.invalidate(c.UserID)
			d.pushReadInboxUpdateToUser(ctx, st, c.UserID, c.PeerID, int64(c.MaxID), c.Pts, now)
		}
		d.log.Debug("rpc: deleteMessages", "viewer", viewerID, "revoke", req.Revoke,
			"ids", deletedIDs, "peers", res.Peers, "actor_pts", actorDeletePts,
			"actor_final_pts", actorFinalPts, "actor_sessions", sentToActor)
		ptsCount := len(deletedIDs) + actorCorrections
		if groupRes != nil {
			ptsCount += groupRes.PtsCount
		}
		d.dialogs.invalidate(viewerID)
		return &tg.MessagesAffectedMessages{Pts: actorFinalPts, PtsCount: ptsCount}, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteMessages", "err", err)
	}
}
