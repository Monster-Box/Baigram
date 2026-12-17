package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) statusForUser(ctx context.Context, st *database.Store, u *database.User, viewerID int64) tg.UserStatusClass {
	if u == nil {
		return userStatusTL(userStatus{Kind: presenceRecently})
	}
	now := int(time.Now().Unix())
	if u.ID == viewerID {
		return userStatusTL(userStatus{Kind: presenceOnline, Expires: now + int(userOnlineTTL/time.Second)})
	}
	visible := true
	if st != nil {
		allowed, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyStatusTimestamp)
		if err != nil || !allowed {
			visible = false
		}
	}
	if !visible {
		return userStatusTL(approximateUserStatus(int(u.LastSeenAt), now))
	}
	return userStatusTL(d.userPresenceStatus(u))
}

func (d *Dispatcher) statusFor(ctx context.Context, st *database.Store, ownerID, viewerID int64) tg.UserStatusClass {
	if ownerID == viewerID {
		return d.statusForUser(ctx, st, &database.User{ID: ownerID}, viewerID)
	}
	u := &database.User{ID: ownerID}
	if st != nil {
		if row, err := st.GetUserByID(ctx, ownerID); err == nil && row != nil {
			u = row
		}
	}
	return d.statusForUser(ctx, st, u, viewerID)
}

func (d *Dispatcher) UserConnected(userID int64) {
	if userID == 0 {
		return
	}
	d.presence.cancelOfflineTimer(userID)
	d.invalidatePresence(userID)
	go d.dispatchOnlineScheduledFor(userID)
}

func (d *Dispatcher) UserDisconnected(userID int64) {
	if userID == 0 {
		return
	}
	d.presence.clearUser(userID)
	d.sessionOfflineAt(userID, [8]byte{}, 0, true, int(time.Now().Unix()))
}

func registerStatusHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountUpdateStatus, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountUpdateStatusRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		status, _ := d.setPresenceFromContext(ctx, st, userID, req.Offline, presencePersistSync)
		d.pushUserStatus(ctx, st, userID, status)
		if !req.Offline {
			d.goPresence(func() {
				defer func() {
					if rec := recover(); rec != nil {
						d.log.Error("rpc: push peer presence panic", "user_id", userID, "panic", rec)
					}
				}()
				pushCtx, cancel := presenceBackgroundContext(ctx, 10*time.Second)
				defer cancel()
				d.pushOnlinePeerStatusesToCurrentSession(pushCtx, userID)
			})
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register account.updateStatus", "err", err)
	}
}
