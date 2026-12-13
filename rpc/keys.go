package rpc

import (
	"context"
	"encoding/hex"
	"time"
)

type tempKeyBinding struct {
	permHex string
	expires time.Time
}

const (
	tempBindingMaxTTL = 24 * time.Hour
	maxTempBindings   = 200000
)

func (d *Dispatcher) bindTempKey(ctx context.Context, tmpHex, permHex string, expiresAtUnix int64) {
	now := time.Now()
	exp := now.Add(tempBindingMaxTTL)
	if expiresAtUnix > 0 {
		if t := time.Unix(expiresAtUnix, 0); t.Before(exp) {
			exp = t
		}
	}
	if exp.Before(now) {
		exp = now.Add(time.Minute)
	}

	d.tempMu.Lock()
	if len(d.tempKeyBindings) >= maxTempBindings {
		d.pruneTempBindingsLocked(now)
		if len(d.tempKeyBindings) >= maxTempBindings {
			var oldestKey string
			var oldestExpiry time.Time
			for k, b := range d.tempKeyBindings {
				if oldestKey == "" || b.expires.Before(oldestExpiry) {
					oldestKey, oldestExpiry = k, b.expires
				}
			}
			if oldestKey != "" {
				delete(d.tempKeyBindings, oldestKey)
			}
		}
	}
	d.tempKeyBindings[tmpHex] = tempKeyBinding{permHex: permHex, expires: exp}
	d.tempMu.Unlock()

	if d.store != nil {
		if err := d.store.SaveTempBinding(ctx, tmpHex, permHex, exp.Unix()); err != nil {
			d.log.Warn("rpc: persist temp binding", "err", err)
		}
	}
}

func (d *Dispatcher) lookupTempBinding(tmpHex string) (string, bool) {
	d.tempMu.Lock()
	defer d.tempMu.Unlock()
	b, ok := d.tempKeyBindings[tmpHex]
	if !ok {
		return "", false
	}
	if time.Now().After(b.expires) {
		delete(d.tempKeyBindings, tmpHex)
		return "", false
	}
	return b.permHex, true
}

func (d *Dispatcher) pruneTempBindingsLocked(now time.Time) {
	for k, b := range d.tempKeyBindings {
		if now.After(b.expires) {
			delete(d.tempKeyBindings, k)
		}
	}
}

func (d *Dispatcher) forgetTempBindings(hexes ...string) {
	d.tempMu.Lock()
	for _, h := range hexes {
		delete(d.tempKeyBindings, h)
	}
	d.tempMu.Unlock()
}

func (d *Dispatcher) LoadTempBindings(ctx context.Context) {
	if d.store == nil {
		return
	}
	binds, err := d.store.LoadTempBindings(ctx, time.Now().Unix())
	if err != nil {
		d.log.Warn("rpc: load temp bindings", "err", err)
		return
	}
	now := time.Now()
	d.tempMu.Lock()
	for _, b := range binds {
		exp := time.Unix(b.ExpiresAt, 0)
		if b.ExpiresAt == 0 {
			exp = now.Add(tempBindingMaxTTL)
		}
		d.tempKeyBindings[b.TempAuthKeyID] = tempKeyBinding{permHex: b.PermAuthKeyID, expires: exp}
	}
	d.tempMu.Unlock()
}

func (d *Dispatcher) PruneTempBindings() {
	d.tempMu.Lock()
	d.pruneTempBindingsLocked(time.Now())
	d.tempMu.Unlock()
}

func (d *Dispatcher) ApplyTempBindings() {
	if d.sessions == nil {
		return
	}
	d.tempMu.Lock()
	snapshot := make(map[string]string, len(d.tempKeyBindings))
	for k, v := range d.tempKeyBindings {
		snapshot[k] = v.permHex
	}
	d.tempMu.Unlock()

	for tmpHex, permHex := range snapshot {
		tmpID, err := hex.DecodeString(tmpHex)
		if err != nil {
			continue
		}
		permID, err := hex.DecodeString(permHex)
		if err != nil {
			continue
		}
		tmpSess, err := d.sessions.GetSessionByAuthKeyID(tmpID)
		if err != nil {
			continue
		}
		permSess, err := d.sessions.GetSessionByAuthKeyID(permID)
		if err != nil {
			continue
		}
		if permSess.UserID() != 0 {
			tmpSess.SetUserID(permSess.UserID())
			tmpSess.SetIdentityKeyHex(permHex)
		}
	}
}
