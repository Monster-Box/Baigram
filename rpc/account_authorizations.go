package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func boolOut(ok bool, err error) (layerx.Out, error) {
	if err != nil {
		return nil, err
	}
	if ok {
		return &tg.BoolTrue{}, nil
	}
	return &tg.BoolFalse{}, nil
}

func registerAuthorizationHandlers(d *Dispatcher) {
	add := func(sym layerx.Sym, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+layerx.SymName(sym), "err", err)
		}
	}

	add(layerx.SymAccountGetAuthorizations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountGetAuthorizationsRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAccountGetAuthorizations(ctx)
	})
	add(layerx.SymAccountResetAuthorization, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountResetAuthorizationRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountResetAuthorization(ctx, req.Hash))
	})
	add(layerx.SymAccountSetAuthorizationTTL, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSetAuthorizationTTLRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountSetAuthorizationTTL(ctx, req.AuthorizationTTLDays))
	})
	add(layerx.SymAccountChangeAuthorizationSettings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountChangeAuthorizationSettingsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountChangeAuthorizationSettings(ctx, req))
	})
	add(layerx.SymAccountGetWebAuthorizations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.onAccountGetWebAuthorizations(ctx)
	})
	add(layerx.SymAccountResetWebAuthorization, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountResetWebAuthorizationRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountResetWebAuthorization(ctx, req.Hash))
	})
	add(layerx.SymAccountResetWebAuthorizations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return boolOut(d.onAccountResetWebAuthorizations(ctx))
	})
}

func (d *Dispatcher) onAccountGetAuthorizations(ctx context.Context) (*tg.AccountAuthorizations, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	limit := d.authorizationListLimit
	if limit <= 0 {
		limit = 200
	}
	items, err := st.ListAuthorizations(ctx, userID, limit)
	if err != nil {
		d.log.Error("rpc: list authorizations", "user_id", userID, "err", err)
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	currentKey := d.sessionIdentityKey(ctx)
	out := &tg.AccountAuthorizations{Authorizations: make([]tg.Authorization, 0, len(items))}
	for _, item := range items {
		out.Authorizations = append(out.Authorizations, d.tgAuthorization(item, currentKey))
		if normalizeKeyHex(item.AuthKeyID) == currentKey {
			out.AuthorizationTTLDays = item.TTLDays
		}
	}
	return out, nil
}

func (d *Dispatcher) onAccountResetAuthorization(ctx context.Context, hash int64) (bool, error) {
	if hash == 0 {
		return false, authErr(400, "HASH_INVALID")
	}
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	currentKey := d.sessionIdentityKey(ctx)
	if currentKey == "" {
		return false, authErr(401, "AUTH_KEY_UNREGISTERED")
	}

	target, found, err := st.AuthorizationByHash(ctx, userID, hash)
	if err != nil {
		return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	targetKey := ""
	if found {
		targetKey = normalizeKeyHex(target.AuthKeyID)
	}
	forbidden, ferr := d.freshResetForbidden(ctx, st, userID, currentKey, targetKey)
	if ferr != nil {
		return false, ferr
	}
	if forbidden {
		return false, authErr(406, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
	}

	deleted, ok, err := st.DeleteAuthorizationByHash(ctx, userID, hash)
	if err != nil {
		return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if ok {
		d.onAuthorizationRevoked(ctx, deleted, normalizeKeyHex(deleted.AuthKeyID) != currentKey)
	}
	return true, nil
}

func (d *Dispatcher) freshResetForbidden(ctx context.Context, st *database.Store,
	userID int64, currentKey, targetKey string) (bool, error) {
	if currentKey == targetKey {
		return false, nil
	}
	current, ok, err := st.AuthorizationByKey(ctx, currentKey)
	if err != nil {
		return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if !ok {
		// 当前会话授权缺失时保守处理, 窗口开启则禁止
		return d.freshResetWindow > 0, nil
	}
	// 未确认的新设备在窗口期内不许踢别的设备, 不能因为存在其他已确认设备就放行
	if current.Unconfirmed {
		if d.freshResetWindow > 0 && time.Since(current.CreatedAt) >= d.freshResetWindow {
			return false, nil
		}
		return true, nil
	}
	if d.freshResetWindow <= 0 {
		return false, nil
	}
	return time.Since(current.CreatedAt) < d.freshResetWindow, nil
}

func (d *Dispatcher) onAccountSetAuthorizationTTL(ctx context.Context, days int) (bool, error) {
	if days < 0 || days > 365 {
		return false, authErr(400, "TTL_DAYS_INVALID")
	}
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	keyHex := d.sessionIdentityKey(ctx)
	if keyHex == "" {
		return false, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	found, err := st.SetAuthorizationTTLDays(ctx, userID, keyHex, days)
	if err != nil {
		return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if !found {
		return false, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	return true, nil
}

func (d *Dispatcher) onAccountChangeAuthorizationSettings(ctx context.Context,
	req *tg.AccountChangeAuthorizationSettingsRequest) (bool, error) {
	if req == nil || req.Hash == 0 {
		return false, authErr(400, "HASH_INVALID")
	}
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}

	var encOff, callOff, confirmed *bool
	if v, ok := req.GetEncryptedRequestsDisabled(); ok {
		encOff = &v
	}
	if v, ok := req.GetCallRequestsDisabled(); ok {
		callOff = &v
	}
	if req.Confirmed {
		v := true
		confirmed = &v
	}
	if encOff == nil && callOff == nil && confirmed == nil {
		return true, nil
	}

	if confirmed != nil {
		selfKey := d.sessionIdentityKey(ctx)
		self, ok, serr := st.AuthorizationByKey(ctx, selfKey)
		if serr != nil {
			return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		//fix: 登录满确认窗口 或 自身已确认 才能确认新设备
		if !ok || (self.Unconfirmed && d.confirmWindow > 0 && time.Since(self.CreatedAt) < d.confirmWindow) {
			return false, authErr(400, "SESSION_TOO_FRESH")
		}
	}

	found, err := st.UpdateAuthorizationSettings(ctx, userID, req.Hash, encOff, callOff, confirmed)
	if err != nil {
		return false, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if found && confirmed != nil {
		if target, ok, lerr := st.AuthorizationByHash(ctx, userID, req.Hash); lerr == nil && ok {
			d.broadcastAuthorizationConfirmed(ctx, st, userID, target)
		}
	}
	return found, nil
}

func (d *Dispatcher) onAccountGetWebAuthorizations(ctx context.Context) (*tg.AccountWebAuthorizations, error) {
	if _, err := requireUser(ctx); err != nil {
		return nil, err
	}
	return &tg.AccountWebAuthorizations{
		Authorizations: []tg.WebAuthorization{},
		Users:          []tg.UserClass{},
	}, nil
}

func (d *Dispatcher) onAccountResetWebAuthorization(ctx context.Context, hash int64) (bool, error) {
	if _, err := requireUser(ctx); err != nil {
		return false, err
	}
	if hash == 0 {
		return false, authErr(400, "HASH_INVALID")
	}
	return true, nil
}

func (d *Dispatcher) onAccountResetWebAuthorizations(ctx context.Context) (bool, error) {
	if _, err := requireUser(ctx); err != nil {
		return false, err
	}
	return true, nil
}
