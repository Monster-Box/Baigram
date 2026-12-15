package rpc

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/phone"
)

func (d *Dispatcher) phoneCallUsers(ctx context.Context, st *database.Store, viewerID int64, call phone.Call) []tg.UserClass {
	if st == nil {
		return []tg.UserClass{}
	}
	ids := []int64{call.AdminID}
	if call.ParticipantID != call.AdminID {
		ids = append(ids, call.ParticipantID)
	}
	aliases := d.contactAliasMapFor(ctx, st, viewerID, ids...)
	users := make([]tg.UserClass, 0, len(ids))
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id == 0 || seen[id] {
			continue
		}
		seen[id] = true
		u, err := st.GetUserByID(ctx, id)
		if err != nil || u == nil {
			continue
		}
		users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
	}
	return users
}

func (d *Dispatcher) phoneCallUpdatesWith(ctx context.Context, st *database.Store, view tg.PhoneCallClass, call phone.Call, viewerID int64) *tg.Updates {
	return &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdatePhoneCall{PhoneCall: view}},
		Users:   d.phoneCallUsers(ctx, st, viewerID, call),
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func (d *Dispatcher) phoneCallUpdates(ctx context.Context, st *database.Store, call phone.Call, viewerID int64) *tg.Updates {
	return d.phoneCallUpdatesWith(ctx, st, tgPhoneCallForViewer(call, viewerID), call, viewerID)
}

func (d *Dispatcher) pushPhoneCall(ctx context.Context, st *database.Store, targetUserID int64, call phone.Call, logMessage string) int {
	if targetUserID == 0 {
		return 0
	}
	n := d.pushToUser(targetUserID, d.phoneCallUpdates(ctx, st, call, targetUserID))
	d.log.Debug(logMessage, "target_user_id", targetUserID, "call_id", call.ID, "sent", n)
	return n
}

func (d *Dispatcher) pushPhoneCallToUserExceptCurrent(ctx context.Context, st *database.Store, targetUserID int64, call phone.Call, logMessage string) int {
	if targetUserID == 0 {
		return 0
	}
	upd := d.phoneCallUpdates(ctx, st, call, targetUserID)
	if d.sessionPushExcept != nil {
		if meta, ok := presenceMetaFromContext(ctx); ok && meta.authKeyHex != "" && meta.sessionID != 0 {
			n := d.sessionPushExcept(targetUserID, meta.authKeyHex, meta.sessionID, upd)
			d.log.Debug(logMessage, "target_user_id", targetUserID, "call_id", call.ID, "sent", n)
			return n
		}
	}
	n := d.pushToUser(targetUserID, upd)
	d.log.Debug(logMessage, "target_user_id", targetUserID, "call_id", call.ID, "sent", n)
	return n
}

func (d *Dispatcher) pushPhoneCallToDevice(ctx context.Context, st *database.Store, targetUserID int64, device phone.SessionRef, call phone.Call, logMessage string) {
	if targetUserID == 0 || device.Zero() || device.SessionID == 0 || d.sessionPush == nil {
		d.log.Debug(logMessage, "target_user_id", targetUserID, "call_id", call.ID, "delivery", "skipped_invalid_device_anchor")
		return
	}
	authKeyHex := hex.EncodeToString(device.RawAuthKeyID[:])
	upd := d.phoneCallUpdates(ctx, st, call, targetUserID)
	if n := d.sessionPush(targetUserID, authKeyHex, device.SessionID, upd); n == 0 {
		d.log.Debug(logMessage, "target_user_id", targetUserID, "call_id", call.ID, "delivery", "session_unreachable")
	}
}

func (d *Dispatcher) pushPhoneCallStopRinging(ctx context.Context, st *database.Store, call phone.Call) int {
	if d.sessionPushExcept == nil {
		return 0
	}
	meta, ok := presenceMetaFromContext(ctx)
	if !ok || meta.authKeyHex == "" || meta.sessionID == 0 {
		return 0
	}
	upd := d.phoneCallUpdatesWith(ctx, st, tgPhoneCallStopRinging(call), call, call.ParticipantID)
	return d.sessionPushExcept(call.ParticipantID, meta.authKeyHex, meta.sessionID, upd)
}

func (d *Dispatcher) pushPhoneCallDiscardedBoth(ctx context.Context, st *database.Store, call phone.Call) {
	d.pushPhoneCallToUserExceptCurrent(ctx, st, call.AdminID, call, "phone call discarded")
	d.pushPhoneCallToUserExceptCurrent(ctx, st, call.ParticipantID, call, "phone call discarded")
}

func (d *Dispatcher) pushPhoneSignalingData(ctx context.Context, st *database.Store, targetUserID int64, device phone.SessionRef, callID int64, data []byte) {
	upd := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdatePhoneCallSignalingData{
			PhoneCallID: callID,
			Data:        append([]byte(nil), data...),
		}},
		Users: []tg.UserClass{},
		Chats: []tg.ChatClass{},
		Date:  int(time.Now().Unix()),
		Seq:   0,
	}
	var obj bin.Object = upd
	if !device.Zero() && device.SessionID != 0 && d.sessionPush != nil {
		authKeyHex := hex.EncodeToString(device.RawAuthKeyID[:])
		if n := d.sessionPush(targetUserID, authKeyHex, device.SessionID, obj); n > 0 {
			return
		}
	}
	d.pushToUser(targetUserID, obj)
}
