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
		res, err := st.DeleteMessagesTx(ctx, viewerID, ids, req.Revoke, now)
		if err != nil {
			return nil, err
		}
		if len(res.Deleted) == 0 {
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
		sentToActor := d.pushToUser(viewerID, &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateDeleteMessages{Messages: deletedIDs, Pts: actorDeletePts, PtsCount: len(deletedIDs)}},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    now,
			Seq:     0,
		})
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
					sentToPeer := d.pushToUser(p, &tg.Updates{
						Updates: []tg.UpdateClass{&tg.UpdateDeleteMessages{Messages: deletedIDs, Pts: pts, PtsCount: len(deletedIDs)}},
						Users:   []tg.UserClass{},
						Chats:   []tg.ChatClass{},
						Date:    now,
						Seq:     0,
					})
					d.log.Debug("rpc: deleteMessages peer push", "viewer", viewerID, "peer", p, "pts", pts, "sessions", sentToPeer)
				}
			}
		}
		for _, c := range res.ReadCorrections {
			d.history.invalidate(c.UserID, c.PeerID)
			d.history.invalidate(c.PeerID, c.UserID)
			d.dialogs.invalidate(c.UserID)
			d.pushToUser(c.UserID, &tg.Updates{
				Updates: []tg.UpdateClass{&tg.UpdateReadHistoryInbox{
					Peer:             &tg.PeerUser{UserID: c.PeerID},
					MaxID:            c.MaxID,
					StillUnreadCount: c.StillUnreadCount,
					Pts:              c.Pts,
					PtsCount:         1,
				}},
				Users: []tg.UserClass{},
				Chats: []tg.ChatClass{},
				Date:  now,
				Seq:   0,
			})
		}
		d.log.Debug("rpc: deleteMessages", "viewer", viewerID, "revoke", req.Revoke,
			"ids", deletedIDs, "peers", res.Peers, "actor_pts", actorDeletePts,
			"actor_final_pts", actorFinalPts, "actor_sessions", sentToActor)
		d.dialogs.invalidate(viewerID)
		return &tg.MessagesAffectedMessages{Pts: actorFinalPts, PtsCount: len(deletedIDs) + actorCorrections}, nil
	}); err != nil {
		d.log.Warn("rpc: register deleteMessages", "err", err)
	}
}
