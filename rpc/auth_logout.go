package rpc
//登出模块
import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)


func (d *Dispatcher) resolvePermKey(ctx context.Context, st *database.Store, keyHex string) string {
	if permHex, ok := d.lookupTempBinding(keyHex); ok && permHex != "" {
		return permHex
	}
	if st != nil {
		if permHex, ok, err := st.LookupTempBinding(ctx, keyHex); err == nil && ok && permHex != "" {
			return permHex
		}
	}
	return ""
}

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

func registerAuthSessionHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAuthLogOut, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AuthLogOutRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		sess := rpcSession(ctx)
		if sess == nil || sess.AuthKey == nil {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		keyHex := sess.AuthKey.AuthKeyIDHex()
		target := d.resolvePermKey(ctx, st, keyHex)
		if target == "" {
			target = keyHex
		}
		temps, err := st.DeleteAuthKeyTree(ctx, target)
		if err != nil {
			return nil, err
		}
		removed := append([]string{target}, temps...)
		d.forgetTempBindings(removed...)
		d.removeKeySessions(removed)
		return &tg.AuthLoggedOut{}, nil
	}); err != nil {
		d.log.Warn("rpc: register auth.logOut", "err", err)
	}

	if err := d.table.Add(layerx.SymAuthResetAuthorizations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AuthResetAuthorizationsRequest); !ok {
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
		keep := make([]string, 0, 2)
		if sess := rpcSession(ctx); sess != nil && sess.AuthKey != nil {
			cur := sess.AuthKey.AuthKeyIDHex()
			keep = append(keep, cur)
			if permHex := d.resolvePermKey(ctx, st, cur); permHex != "" {
				keep = append(keep, permHex)
			}
		}
		deleted, err := st.DeleteUserAuthKeysExcept(ctx, viewerID, keep)
		if err != nil {
			return nil, err
		}
		d.forgetTempBindings(deleted...)
		if d.sessions != nil {
			keepSet := make(map[string]struct{}, len(keep))
			for _, k := range keep {
				keepSet[strings.ToLower(k)] = struct{}{}
			}
			for _, session := range d.sessions.AllSessions() {
				if session.UserID() != viewerID {
					continue
				}
				if _, ok := keepSet[strings.ToLower(session.AuthKey.AuthKeyIDHex())]; ok {
					continue
				}
				d.sessions.RemoveSession(session.AuthKeyIDBytes())
			}
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register auth.resetAuthorizations", "err", err)
	}
}
