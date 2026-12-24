package rpc

import (
	"context"
	"strings"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	authorizationConfirmWindow     = 24 * time.Hour
	AuthorizationAutoConfirmPeriod = 7 * 24 * time.Hour
)

func (d *Dispatcher) authorizationLabels(a database.Authorization) (device, location string) {
	device = sanitizeAuthorizationText(a.DeviceModel, 128)
	if device == "" {
		device = sanitizeAuthorizationText(authorizationPlatform(int32(a.APID)), 64)
	}
	if device == "" {
		device = authorizationLocationUnknown
	}
	country, region := d.authorizationLocation(a.IP)
	parts := make([]string, 0, 2)
	for _, v := range []string{country, region} {
		if v = strings.TrimSpace(v); v != "" {
			parts = append(parts, v)
		}
	}
	location = strings.Join(parts, ", ")
	if location == "" {
		location = authorizationLocationUnknown
	}
	if ip := strings.TrimSpace(a.IP); ip != "" {
		location += " (IP=" + ip + ")"
	}
	return device, sanitizeAuthorizationText(location, 128)
}

func newAuthorizationUpdate(a database.Authorization, device, location string, unconfirmed bool) *tg.UpdateNewAuthorization {
	upd := &tg.UpdateNewAuthorization{Hash: a.Hash, Unconfirmed: unconfirmed}
	//fix: date/device/location 和 unconfirmed 共用 flags.0, confirmed update 只能带 hash
	if !unconfirmed {
		return upd
	}
	upd.SetDate(int(a.CreatedAt.Unix()))
	if device != "" {
		upd.SetDevice(device)
	}
	if location != "" {
		upd.SetLocation(location)
	}
	return upd
}

func (d *Dispatcher) pushNewAuthorization(userID int64, keys []string, upd *tg.UpdateNewAuthorization) {
	obj := &tg.Updates{Updates: []tg.UpdateClass{upd}, Date: int(int(time.Now().Unix()))}
	if len(keys) == 0 {
		if d.push != nil {
			d.push(userID, obj)
		}
		return
	}
	if d.pushKeys != nil {
		d.pushKeys(userID, keys, obj)
	}
}

// registerNewAuthorization asks eligible sessions (confirmed, or logged in
// longer than the confirm window) to confirm a fresh login.
func (d *Dispatcher) registerNewAuthorization(ctx context.Context, st *database.Store, userID int64, keyHex string) {
	if d.confirmWindow <= 0 {
		return
	}
	old, err := st.PromptAuthorizations(ctx, userID, keyHex, time.Now().Add(-d.confirmWindow))
	if err != nil {
		d.log.Warn("rpc: load prompt authorizations", "user_id", userID, "err", err)
		return
	}
	if len(old) == 0 {
		return
	}
	if err := st.SetAuthorizationUnconfirmed(ctx, keyHex, true); err != nil {
		d.log.Warn("rpc: mark authorization unconfirmed", "user_id", userID, "err", err)
		return
	}
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found {
		return
	}
	keys := make([]string, 0, len(old))
	for _, a := range old {
		keys = append(keys, normalizeKeyHex(a.AuthKeyID))
	}
	device, location := d.authorizationLabels(row)
	d.pushNewAuthorization(userID, keys, newAuthorizationUpdate(row, device, location, true))
	d.log.Debug("rpc: new authorization awaiting confirmation", "user_id", userID, "hash", row.Hash, "notified", len(keys))
}

// confirmAuthorization tells other sessions that a fresh login is confirmed.
func (d *Dispatcher) broadcastAuthorizationConfirmed(ctx context.Context, st *database.Store, userID int64, target database.Authorization) {
	targetKey := normalizeKeyHex(target.AuthKeyID)
	items, err := st.ListAuthorizations(ctx, userID, 1000)
	if err != nil {
		d.log.Warn("rpc: load authorizations for confirm push", "user_id", userID, "err", err)
		return
	}
	keys := make([]string, 0, len(items))
	for _, a := range items {
		//fix: 新登录端自己不收确认广播
		if key := normalizeKeyHex(a.AuthKeyID); key != "" && key != targetKey {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return
	}
	d.pushNewAuthorization(userID, keys, newAuthorizationUpdate(target, "", "", false))
}
