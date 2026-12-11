package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	lastSeenRecently = 3 * 24 * 3600
	lastSeenWeek     = 7 * 24 * 3600
	lastSeenMonth    = 30 * 24 * 3600
	onlineStatusTTL  = 300
	presenceCacheTTL = time.Second
)

type presenceEntry struct {
	online     bool
	lastActive int
	expires    time.Time
}

func (d *Dispatcher) SetLiveConn(f func(userID int64) bool) { d.liveConn = f }

func (d *Dispatcher) invalidatePresence(userID int64) {
	d.presenceMu.Lock()
	delete(d.presenceCache, userID)
	d.presenceMu.Unlock()
}

func (d *Dispatcher) userPresence(ctx context.Context, st *database.Store, userID int64) (bool, int) {
	now := time.Now()
	d.presenceMu.Lock()
	if e, ok := d.presenceCache[userID]; ok && now.Before(e.expires) {
		d.presenceMu.Unlock()
		return e.online, e.lastActive
	}
	d.presenceMu.Unlock()

	p := st.Presence(ctx, userID)
	var online bool
	switch {
	case p.Online:
		online = true
	case p.ExplicitOffline:
		online = false
	default:
		online = d.liveConn != nil && d.liveConn(userID)
	}

	d.presenceMu.Lock()
	d.presenceCache[userID] = presenceEntry{online: online, lastActive: p.LastActive, expires: now.Add(presenceCacheTTL)}
	d.presenceMu.Unlock()
	return online, p.LastActive
}

func userStatusClass(online bool, lastActive int, hidden bool) tg.UserStatusClass {
	if hidden {
		switch age := time.Now().Unix() - int64(lastActive); {
		case lastActive > 0 && age < lastSeenRecently:
			return &tg.UserStatusRecently{}
		case lastActive > 0 && age < lastSeenWeek:
			return &tg.UserStatusLastWeek{}
		case lastActive > 0 && age < lastSeenMonth:
			return &tg.UserStatusLastMonth{}
		default:
			return &tg.UserStatusEmpty{}
		}
	}
	if online {
		return &tg.UserStatusOnline{Expires: int(time.Now().Unix()) + onlineStatusTTL}
	}
	if lastActive > 0 {
		return &tg.UserStatusOffline{WasOnline: lastActive}
	}
	return &tg.UserStatusEmpty{}
}

func (d *Dispatcher) statusFor(ctx context.Context, st *database.Store, ownerID, viewerID int64) tg.UserStatusClass {
	online, lastActive := d.userPresence(ctx, st, ownerID)
	if ownerID == viewerID {
		return userStatusClass(true, lastActive, false)
	}
	hidden := false
	allowed, err := d.canViewPrivacy(ctx, st, ownerID, viewerID, database.PrivacyKeyStatusTimestamp)
	if err != nil || !allowed {
		hidden = true
	}
	return userStatusClass(online, lastActive, hidden)
}

func (d *Dispatcher) broadcastUserStatus(ctx context.Context, st *database.Store, userID int64) {
	peers, err := st.ConversationPeers(ctx, userID)
	if err != nil {
		return
	}
	date := int(time.Now().Unix())
	for _, peerID := range peers {
		d.pushToUser(peerID, &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateUserStatus{
				UserID: userID,
				Status: d.statusFor(ctx, st, userID, peerID),
			}},
			Users: []tg.UserClass{},
			Chats: []tg.ChatClass{},
			Date:  date,
			Seq:   0,
		})
	}
}

func (d *Dispatcher) UserConnected(userID int64) {
	if d.store == nil || userID == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = d.store.ClearOffline(ctx, userID)
	d.invalidatePresence(userID)
	go d.dispatchOnlineScheduledFor(userID)
}

func (d *Dispatcher) UserDisconnected(userID int64) {
	if d.store == nil || userID == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.store.SetOffline(ctx, userID)
	d.invalidatePresence(userID)
	d.broadcastUserStatus(ctx, d.store, userID)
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
		if req.Offline {
			_ = st.SetOffline(ctx, userID)
		} else {
			_ = st.MarkOnline(ctx, userID)
		}
		d.invalidatePresence(userID)
		d.broadcastUserStatus(ctx, st, userID)
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register account.updateStatus", "err", err)
	}
}
