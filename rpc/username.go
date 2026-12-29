package rpc

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	minUsernameLen = 5
	maxUsernameLen = 32
)

func registerUsernameHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountUpdateUsername, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountUpdateUsernameRequest)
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

		username := req.Username
		if username != "" && !validUsername(username) {
			return nil, authErr(400, "USERNAME_INVALID")
		}
		if username != "" && reservedUsername(username) && userID != venueSearchBotID {
			return nil, authErr(400, "USERNAME_OCCUPIED")
		}
		u, err := st.SetUsername(ctx, userID, username)
		if errors.Is(err, database.ErrUsernameTaken) {
			return nil, authErr(400, "USERNAME_OCCUPIED")
		}
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		if err != nil {
			return nil, err
		}
		return d.userTLFor(ctx, st, u, userID), nil
	}); err != nil {
		d.log.Warn("rpc: register updateUsername", "err", err)
	}
}

func registerCheckUsernameHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountCheckUsername, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountCheckUsernameRequest)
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

		if req.Username == "" || !validUsername(req.Username) {
			return &tg.BoolFalse{}, nil
		}
		if reservedUsername(req.Username) && userID != venueSearchBotID {
			return &tg.BoolFalse{}, nil
		}
		if err := d.allowUserRate(ctx, st, "check", userID, checkUsernameRateMax); err != nil {
			return nil, err
		}
		taken, err := st.UsernameTaken(ctx, req.Username, userID)
		if err != nil {
			return nil, err
		}
		if taken {
			return &tg.BoolFalse{}, nil
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register checkUsername", "err", err)
	}
}

func validUsername(s string) bool {
	if len(s) < minUsernameLen || len(s) > maxUsernameLen {
		return false
	}
	if s[len(s)-1] == '_' {
		return false
	}
	if !isUsernameLetter(s[0]) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !isUsernameLetter(c) && !(c >= '0' && c <= '9') && c != '_' {
			return false
		}
	}
	return true
}

func isUsernameLetter(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
