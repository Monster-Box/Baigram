package rpc

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

const maxAgeYears = 150

func registerBirthdayHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountUpdateBirthday, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountUpdateBirthdayRequest)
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

		day, month, year := 0, 0, 0
		if b, ok := req.GetBirthday(); ok {
			if !validBirthday(b) {
				return nil, authErr(400, "BIRTHDAY_INVALID")
			}
			day, month = b.Day, b.Month
			if y, ok := b.GetYear(); ok {
				year = y
			}
		}
		if err := st.UpdateUserBirthday(ctx, userID, day, month, year); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
			return nil, err
		}
		if u, err := st.GetUserByID(ctx, userID); err == nil && u != nil {
			d.pushToUserAsync(userID, &tg.Updates{
				Updates: []tg.UpdateClass{&tg.UpdateUser{UserID: userID}},
				Users:   []tg.UserClass{d.userTLFor(ctx, st, u, userID)},
				Chats:   []tg.ChatClass{},
				Date:    int(time.Now().Unix()),
				Seq:     0,
			})
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register updateBirthday", "err", err)
	}
}

func validBirthday(b tg.Birthday) bool {
	if b.Month < 1 || b.Month > 12 || b.Day < 1 || b.Day > 31 {
		return false
	}
	year, hasYear := b.GetYear()
	if !hasYear {
		t := time.Date(2000, time.Month(b.Month), b.Day, 0, 0, 0, 0, time.UTC)
		return t.Day() == b.Day && int(t.Month()) == b.Month
	}
	now := time.Now().UTC()
	if year < 1 || year > now.Year() || now.Year()-year > maxAgeYears {
		return false
	}
	t := time.Date(year, time.Month(b.Month), b.Day, 0, 0, 0, 0, time.UTC)
	if t.Day() != b.Day || int(t.Month()) != b.Month {
		return false
	}
	return !t.After(now)
}
