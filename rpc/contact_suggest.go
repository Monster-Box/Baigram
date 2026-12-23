package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// requireSuggestHistory enforces that contact suggestions (photo, birthday)
// are only allowed once the two users have exchanged at least one message.
func requireSuggestHistory(ctx context.Context, st *database.Store, viewerID, targetID int64) error {
	has, err := st.ConversationHasUserMessage(ctx, viewerID, targetID)
	if err != nil {
		return err
	}
	if !has {
		return authErr(400, "BAD_REQUEST")
	}
	return nil
}

func registerContactSuggestHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymUsersSuggestBirthday, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UsersSuggestBirthdayRequest)
		if !ok {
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
		target, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		if target.ID == viewerID {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		day, month, year := req.Birthday.Day, req.Birthday.Month, req.Birthday.Year
		if !validBirthday(req.Birthday) {
			return nil, authErr(400, "BIRTHDAY_INVALID")
		}
		if err := requireSuggestHistory(ctx, st, viewerID, target.ID); err != nil {
			return nil, err
		}
		if target.BirthdayDay != 0 && target.BirthdayMonth != 0 {
			visible, err := d.canViewPrivacy(ctx, st, target.ID, viewerID, database.PrivacyKeyBirthday)
			if err != nil {
				return nil, err
			}
			if visible {
				return nil, authErr(400, "BIRTHDAY_ALREADY")
			}
		}
		if err := st.SetBirthdaySuggestion(ctx, viewerID, target.ID, day, month, year); err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		msg, fromPts, toPts, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
			FromID: viewerID, ToID: target.ID,
			Action:     int(layerx.SymMessageActionSuggestBirthday),
			ActionInt:  int32(day&0xff) | (int32(month&0xff) << 8),
			ActionLong: int64(year),
			Date:       now,
		})
		if err != nil {
			return nil, err
		}
		d.history.invalidate(viewerID, target.ID)
		d.history.invalidate(target.ID, viewerID)
		d.dialogs.invalidate(viewerID)
		d.dialogs.invalidate(target.ID)
		d.pushMessageTo(ctx, st, msg, viewerID, fromPts)
		d.pushMessageTo(ctx, st, msg, target.ID, toPts)
		me, err := st.GetUserByID(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, target.ID)
		return &tg.Updates{
			Updates: []tg.UpdateClass{
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: fromPts, PtsCount: 1},
			},
			Users: []tg.UserClass{
				d.userTLFor(ctx, st, contactDisplay(target, aliases), viewerID),
				d.userTLFor(ctx, st, me, viewerID),
			},
			Chats: []tg.ChatClass{},
			Date:  now,
			Seq:   0,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register users.suggestBirthday", "err", err)
	}
}
