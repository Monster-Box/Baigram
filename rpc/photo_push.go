package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)


const defaultSelfPhotoEchoPushDelay = 500 * time.Millisecond
func (d *Dispatcher) pushSelfPhotoUpdate(ctx context.Context, st *database.Store, userID int64) {
	if d == nil || st == nil || userID == 0 {
		return
	}
	u, err := st.GetUserByID(ctx, userID)
	if err != nil {
		d.log.Debug("push self photo update: load user", "user_id", userID, "err", err)
		return
	}
	updates := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateUser{UserID: userID}},
		Users:   []tg.UserClass{d.userTLFor(ctx, st, u, userID)},
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
	d.pushSelfPhotoUpdateToOtherSessions(ctx, userID, updates)
	d.pushSelfPhotoUpdateToCurrentSession(ctx, userID, updates)
}

func (d *Dispatcher) pushSelfPhotoUpdateToOtherSessions(ctx context.Context, userID int64, obj bin.Object) {
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" && d.sessionPushExcept != nil {
		d.sessionPushExcept(userID, meta.authKeyHex, meta.sessionID, obj)
		return
	}
	d.pushToUser(userID, obj)
}

func (d *Dispatcher) pushSelfPhotoUpdateToCurrentSession(ctx context.Context, userID int64, obj bin.Object) {
	if d.sessionPush == nil {
		return
	}
	authKeyHex, sessionID, ok := selfPhotoCurrentSession(ctx)
	if !ok {
		return
	}
	push := func() {
		d.sessionPush(userID, authKeyHex, sessionID, obj)
	}
	if d.selfPhotoEchoPushDelay <= 0 {
		push()
		return
	}
	d.afterFunc(d.selfPhotoEchoPushDelay, push)
}

func selfPhotoCurrentSession(ctx context.Context) (string, int64, bool) {
	if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" {
		return meta.authKeyHex, meta.sessionID, true
	}
	if sess := rpcSession(ctx); sess != nil && sess.AuthKey != nil {
		if key := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex()); key != "" {
			return key, 0, true
		}
	}
	return "", 0, false
}
