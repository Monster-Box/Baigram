package rpc

//登出模块
import (
	"context"
	"encoding/hex"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) removeKeySessions(hexes []string) {
	if d.sessions == nil {
		return
	}
	for _, h := range hexes {
		if raw, err := hex.DecodeString(h); err == nil {
			d.sessions.RemoveSession(raw)
		}
	}
}

// removeKeySessionsIfCleared 只回收仍处于撤销态的会话, 窗口内重新登录的不动
func (d *Dispatcher) removeKeySessionsIfCleared(hexes []string) {
	if d.sessions == nil || len(hexes) == 0 {
		return
	}
	set := make(map[string]struct{}, len(hexes))
	for _, h := range hexes {
		set[normalizeKeyHex(h)] = struct{}{}
	}
	for _, sess := range d.sessions.AllSessions() {
		if sess.AuthKey == nil {
			continue
		}
		if _, ok := set[normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())]; !ok {
			continue
		}
		if sess.UserID() == 0 && sess.IdentityKeyHex() == "" {
			d.sessions.RemoveSession(sess.AuthKeyIDBytes())
		}
	}
}

func registerAuthSessionHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthLogOut, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AuthLogOutRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAuthLogOut(ctx)
	}); err != nil {
		d.log.Warn("rpc: register auth.logOut", "err", err)
	}

	if err := d.table.Add(layerx.SymAuthResetAuthorizations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AuthResetAuthorizationsRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if err := d.resetOtherAuthorizations(ctx); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register auth.resetAuthorizations", "err", err)
	}
}

func (d *Dispatcher) onAuthLogOut(ctx context.Context) (*tg.AuthLoggedOut, error) {
	sess := rpcSession(ctx)
	if sess == nil || sess.AuthKey == nil {
		return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	keyHex := d.identityKeyHex(sess)
	if keyHex == "" {
		keyHex = normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	}
	if keyHex == "" {
		return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
	}

	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	row, found, aerr := st.AuthorizationByKey(ctx, keyHex)
	if aerr != nil {
		d.log.Error("auth: load authorization on logout", "err", aerr)
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	// A session whose authorization is still password_pending (2FA login not
	// finished) cancels the unfinished login: the pending row is marked
	// cancelled so it stays in the device list as an incomplete login but can
	// no longer be promoted by auth.checkPassword, and 777000 notifies the
	// account's other devices. The auth key and its connection stay alive so
	// the client can start a new login on the same key. Branch on the stored
	// row, not sess.UserID(), so a pending key restored after restart still
	// takes this path.
	if found && row.PasswordPending {
		marked, merr := st.CancelPendingAuthorization(ctx, keyHex, row.UserID)
		if merr != nil {
			d.log.Error("auth: cancel pending authorization", "err", merr)
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		if marked {
			if d.loginTokens != nil {
				d.loginTokens.clearIdentity(keyHex)
			}
			// Notify the account's other devices once per incomplete login;
			// sendIncompleteLoginNotice claims the dedupe slot itself.
			if u, uerr := st.GetUserByID(ctx, row.UserID); uerr == nil && u != nil {
				if nerr := d.sendIncompleteLoginNotice(ctx, st, u, row); nerr != nil {
					d.log.Warn("rpc: send incomplete login notice", "user_id", row.UserID, "err", nerr)
				}
			}
			d.removeAuthzIfPending(keyHex)
			if sess != nil {
				sess.SetUserID(0)
			}
			d.log.Info("auth: incomplete login cancelled", "key_prefix", keyHex[:min(8, len(keyHex))])
			return &tg.AuthLoggedOut{}, nil
		}
		// The row changed concurrently: either it was already cancelled or
		// auth.checkPassword promoted it. Reload before deciding.
		row, found, aerr = st.AuthorizationByKey(ctx, keyHex)
		if aerr != nil {
			d.log.Error("auth: reload authorization on logout", "err", aerr)
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		if found && row.PasswordPending {
			// Already cancelled: idempotent logout, no duplicate notice.
			if d.loginTokens != nil {
				d.loginTokens.clearIdentity(keyHex)
			}
			d.removeAuthzIfPending(keyHex)
			if sess != nil {
				sess.SetUserID(0)
			}
			return &tg.AuthLoggedOut{}, nil
		}
	}
	//fix: 只有登记过的key才能登出, 纯握手未登录的key按官方回401
	if !found {
		if _, ok, kerr := st.AuthKeyByID(ctx, keyHex); kerr != nil {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		} else if !ok {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
	}
	if err := st.DeleteAuthorizationByKey(ctx, keyHex); err != nil {
		d.log.Error("auth: delete authorization on logout", "err", err)
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	d.removeAuthz(keyHex)
	temps, err := st.DeleteAuthKeyTree(ctx, keyHex)
	if err != nil {
		d.log.Error("auth: delete auth key tree", "err", err)
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}

	removed := append([]string{keyHex}, temps...)
	userID := sess.UserID()
	if userID == 0 && found {
		userID = row.UserID
	}
	if userID != 0 {
		d.setPresenceFromContext(ctx, st, userID, true, presencePersistSync)
		d.presence.clearSessionsForAuthKeys(removed)
		if key, ok := presenceSessionKeyFromContext(ctx); ok {
			d.presence.clearSession(key)
		}
		d.unbindPresenceConns(removed)
		status := d.userPresenceStatus(&database.User{ID: userID, LastSeenAt: int64(time.Now().Unix())})
		d.pushUserStatus(ctx, st, userID, status)
	}
	d.forgetTempBindings(removed...)
	//fix: 登出也要断连接, 延迟到回包之后再关
	if d.closeConns != nil {
		d.afterFunc(currentDeviceKickDelay, func() {
			d.closeConns(removed)
		})
	}
	d.removeKeySessions(removed)
	d.log.Info("auth: logout", "key_prefix", keyHex[:min(8, len(keyHex))])
	return &tg.AuthLoggedOut{}, nil
}

func (d *Dispatcher) resetOtherAuthorizations(ctx context.Context) error {
	userID, err := requireUser(ctx)
	if err != nil {
		return err
	}
	st, err := authStore(d)
	if err != nil {
		return err
	}
	currentKey := d.sessionIdentityKey(ctx)
	if currentKey == "" {
		return authErr(401, "AUTH_KEY_UNREGISTERED")
	}

	forbidden, err := d.freshResetForbidden(ctx, st, userID, currentKey, "")
	if err != nil {
		return err
	}
	if forbidden {
		return authErr(406, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
	}

	deleted, err := st.DeleteAuthorizationsExcept(ctx, userID, currentKey)
	if err != nil {
		d.log.Error("rpc: reset authorizations", "user_id", userID, "err", err)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	for _, a := range deleted {
		d.onAuthorizationRevoked(ctx, a, true)
	}
	d.log.Info("auth: reset authorizations", "user_id", userID, "revoked", len(deleted))
	return nil
}
