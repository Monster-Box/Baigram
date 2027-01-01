package rpc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// 2FA notifications sent by the 777000 service account, plus the 7-day
// password reset flow and its inline "Cancel Reset Request" button.

const (
	passwordResetWait            = 7 * 24 * time.Hour
	passwordResetCallbackCancel  = "cancel_password_reset"
	passwordResetButtonText      = "Cancel Reset Request"
	passwordResetCanceledText    = "❌ Already Canceled"
	passwordResetCanceledSuffix  = "\n\n" + passwordResetCanceledText
	twoStepEnabledNoticeTemplate = "Two-Step Verification enabled. Dear %s, a Two-Step Verification password was set up for your account on %s.\n\n" +
		"Device: %s\nLocation: %s\n\n" +
		"If you didn’t request this, review your Active Sessions: Settings > Devices (or Privacy & Security > Active Sessions)."
	twoStepDisabledNoticeTemplate = "Two-Step Verification disabled. Dear %s, your Two-Step Verification password has been disabled on %s.\n\n" +
		"Device: %s\nLocation: %s\n\n" +
		"If you don't recognize this activity, review your Active Sessions: Settings > Devices (or Privacy & Security > Active Sessions)."
	passwordResetRequestTemplate = "IMPORTANT. Request to reset password.\n\n" +
		"Dear %s, we received a request to reset your %s password on %s. If this wasn't you and you don't want to reset your password, please click the button below.\n\n" +
		"Location: %s\nDevice: %s\n\n" +
		"You have 7 days to cancel the password reset request in Settings – or using the button below.\n\n" +
		"If you don't cancel the process until %s, it will become possible to change your 2-Step Verification password in Settings without knowing the current password.\n\n" +
		"Stay safe,\nThe %s Team"
)

// currentSessionAuthorization returns the authorization row of the current
// session (device and IP used by the 777000 notices), falling back to the
// session's own device info when no row exists.
func (d *Dispatcher) currentSessionAuthorization(ctx context.Context, st *database.Store) database.Authorization {
	sess := rpcSession(ctx)
	if sess == nil || sess.AuthKey == nil {
		return database.Authorization{}
	}
	if row, found, err := st.AuthorizationByKey(ctx, d.identityKeyHex(sess)); err == nil && found {
		return row
	}
	deviceModel, systemVersion, appVersion, apiID := sess.DeviceInfo()
	return database.Authorization{
		DeviceModel:   deviceModel,
		SystemVersion: systemVersion,
		AppVersion:    appVersion,
		APID:          int(apiID),
		IP:            sess.LastIP(),
	}
}

// sendTwoStepNotice sends the "Two-Step Verification enabled/disabled" 777000 message.
func (d *Dispatcher) sendTwoStepNotice(ctx context.Context, st *database.Store, u *database.User, a database.Authorization, enabled bool) error {
	if u == nil {
		return nil
	}
	now := time.Now().UTC().Format(newLoginTimeLayout)
	device := newLoginDeviceLabel(a)
	location := d.newLoginLocationLabel(a.IP)
	var text string
	var pairs [][2]string
	if enabled {
		text = fmt.Sprintf(twoStepEnabledNoticeTemplate, newLoginDisplayName(u), now, device, location)
		pairs = [][2]string{{"Two-Step Verification enabled.", "Two-Step Verification enabled."}}
	} else {
		text = fmt.Sprintf(twoStepDisabledNoticeTemplate, newLoginDisplayName(u), now, device, location)
		pairs = [][2]string{{"Two-Step Verification disabled.", "Two-Step Verification disabled."}}
	}
	_, _, err := d.sendOfficialMessage(ctx, st, u.ID, text, messageEntitiesFor(text, pairs), nil)
	return err
}

// sendPasswordResetRequestNotice sends the "Request to reset password" 777000
// message with the inline Cancel Reset Request button.
func (d *Dispatcher) sendPasswordResetRequestNotice(ctx context.Context, st *database.Store, u *database.User, a database.Authorization, until time.Time) (*database.Message, error) {
	now := time.Now().UTC().Format(newLoginTimeLayout)
	name := officialDisplayName(ctx, st)
	text := fmt.Sprintf(passwordResetRequestTemplate,
		newLoginDisplayName(u),
		name,
		now,
		d.newLoginLocationLabel(a.IP),
		newLoginDeviceLabel(a),
		until.UTC().Format(newLoginTimeLayout),
		name,
	)
	ents := messageEntitiesFor(text, [][2]string{
		{"IMPORTANT. Request to reset password.", "IMPORTANT. Request to reset password."},
		{"You have 7 days", "7 days"},
		{"without knowing the current password.", "without knowing the current password."},
	})
	markup := encodeReplyMarkup(database.ReplyMarkup{
		Inline: [][]database.InlineButton{{{Text: passwordResetButtonText, Data: passwordResetCallbackCancel}}},
	})
	msg, _, err := d.sendOfficialMessageWithMarkup(ctx, st, u.ID, text, ents, markup, nil)
	return msg, err
}

// editPasswordResetCanceled appends "❌ Already Canceled" to the reset-request
// 777000 message, removes its button and pushes the edit to the user's sessions.
func (d *Dispatcher) editPasswordResetCanceled(ctx context.Context, st *database.Store, userID, msgID int64) error {
	return d.editOfficialCanceled(ctx, st, userID, msgID, false)
}

// editOfficialCanceled appends "❌ Already Canceled" to a 777000 request
// message, clears its inline markup and pushes the edit to the user's sessions.
// With stripURL the confirmation link entity is dropped as well.
func (d *Dispatcher) editOfficialCanceled(ctx context.Context, st *database.Store, userID, msgID int64, stripURL bool) error {
	if msgID == 0 {
		return nil
	}
	msg, err := st.GetMessageInConv(ctx, userID, OfficialUserID, msgID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if msg.FromID != OfficialUserID || strings.HasSuffix(msg.Text, passwordResetCanceledSuffix) {
		return nil
	}
	text := msg.Text + passwordResetCanceledSuffix
	ents := decodeMessageEntities(msg.Entities)
	if stripURL {
		kept := make([]tg.MessageEntityClass, 0, len(ents))
		for _, e := range ents {
			if _, isURL := e.(*tg.MessageEntityURL); isURL {
				continue
			}
			kept = append(kept, e)
		}
		ents = kept
	}
	raw, err := encodeMessageEntities(ents)
	if err != nil {
		return err
	}
	now := int(time.Now().Unix())
	edited, _, peerPts, err := st.EditMessage(ctx, msgID, OfficialUserID, text, true, raw, now,
		database.MessageEditFlags{SetReplyMarkup: true})
	if err != nil {
		return err
	}
	d.history.invalidate(userID, OfficialUserID)
	d.history.invalidate(OfficialUserID, userID)
	d.dialogs.invalidate(userID)
	d.dialogs.invalidate(OfficialUserID)

	me, err := st.GetUserByID(ctx, userID)
	if err != nil {
		return err
	}
	official, err := st.GetUserByID(ctx, OfficialUserID)
	if err != nil {
		return err
	}
	upd := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateEditMessage{
			Message: d.messageTL(ctx, st, edited, userID),
			Pts:     peerPts,
		}},
		Users: []tg.UserClass{
			d.userTLFor(ctx, st, official, userID),
			d.userTLFor(ctx, st, me, userID),
		},
		Chats: []tg.ChatClass{},
		Date:  now,
	}
	d.pushMessageUpdateToUser(ctx, st, userID, edited.ID, upd)
	return nil
}

func messageHasCallbackData(raw []byte, data string) bool {
	if len(raw) == 0 {
		return false
	}
	var rm database.ReplyMarkup
	if err := json.Unmarshal(raw, &rm); err != nil {
		return false
	}
	for _, row := range rm.Inline {
		for _, b := range row {
			if b.Data == data {
				return true
			}
		}
	}
	return false
}

// beginPasswordReset schedules the 7-day password reset request (777000 notice
// with the Cancel Reset Request button) or applies it when the wait elapsed. It
// returns the remaining wait in seconds, or done=true when the account has
// already been deleted.
func (d *Dispatcher) beginPasswordReset(ctx context.Context, st *database.Store, ident passwordFlowIdentity, p database.UserPassword, now time.Time) (wait int64, done bool, err error) {
	if p.PendingResetDate > 0 {
		if now.Unix() < int64(p.PendingResetDate) {
			return int64(p.PendingResetDate) - now.Unix(), false, nil
		}
		// The 7-day wait already elapsed: apply the reset now.
		applied, err := d.applyExpiredPasswordReset(ctx, st, ident.UserID, ident.KeyHex)
		if err != nil {
			return 0, false, err
		}
		if !applied {
			// A concurrent decline/cancel cleared the pending reset first.
			return 0, false, authErr(400, "RESET_REQUEST_MISSING")
		}
		return 0, true, nil
	}
	u, err := st.GetUserByID(ctx, ident.UserID)
	if err != nil {
		return 0, false, err
	}
	until := now.Add(passwordResetWait)
	msg, err := d.sendPasswordResetRequestNotice(ctx, st, u, ident.Row, until)
	if err != nil {
		d.log.Error("rpc: send password reset request notice", "user_id", ident.UserID, "err", err)
		return 0, false, authErr(500, "INTERNAL")
	}
	p.PendingResetDate = int(until.Unix())
	if msg != nil {
		p.ResetMessageID = msg.ID
	}
	if err := st.SaveUserPassword(ctx, p); err != nil {
		return 0, false, err
	}
	return int64(passwordResetWait / time.Second), false, nil
}

func (d *Dispatcher) onAccountResetPassword(ctx context.Context) (layerx.Out, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return nil, err
	}
	p, found, err := st.GetUserPassword(ctx, ident.UserID)
	if err != nil {
		return nil, err
	}
	if !found || !p.HasPassword {
		return nil, authErr(400, "PASSWORD_EMPTY")
	}
	if p.RecoveryEmail != "" && p.EmailConfirmed {
		// With a confirmed recovery email the user must recover via email
		// instead of the destructive 7-day account reset.
		return nil, authErr(400, "PASSWORD_RECOVERY_NA")
	}
	now := time.Now()
	wait, done, err := d.beginPasswordReset(ctx, st, ident, p, now)
	if err != nil {
		return nil, err
	}
	if done {
		return &tg.AccountResetPasswordOk{}, nil
	}
	return &tg.AccountResetPasswordRequestedWait{UntilDate: int(now.Unix() + wait)}, nil
}

func (d *Dispatcher) onAccountDeclinePasswordReset(ctx context.Context) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	if u, uerr := st.GetUserByID(ctx, userID); uerr != nil || u == nil || u.Deleted {
		return false, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return false, err
	}
	if !found || p.PendingResetDate == 0 {
		return false, authErr(400, "RESET_REQUEST_MISSING")
	}
	msgID := p.ResetMessageID
	p.PendingResetDate = 0
	p.ResetMessageID = 0
	if err := st.SaveUserPassword(ctx, p); err != nil {
		return false, err
	}
	if err := d.editPasswordResetCanceled(ctx, st, userID, msgID); err != nil {
		d.log.Warn("rpc: edit canceled password reset notice", "user_id", userID, "err", err)
	}
	return true, nil
}

func (d *Dispatcher) onMessagesGetBotCallbackAnswer(ctx context.Context, req *tg.MessagesGetBotCallbackAnswerRequest) (*tg.MessagesBotCallbackAnswer, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if req.Game {
		return &tg.MessagesBotCallbackAnswer{}, nil
	}
	peer, ok := req.Peer.(*tg.InputPeerUser)
	if !ok || peer == nil || peer.UserID != OfficialUserID {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	data, hasData := req.GetData()
	if !hasData || len(data) == 0 || len(data) > 64 {
		return nil, authErr(400, "DATA_INVALID")
	}
	if req.MsgID <= 0 {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	msg, err := st.GetMessageInConv(ctx, userID, OfficialUserID, int64(req.MsgID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "MESSAGE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if msg.FromID != OfficialUserID || !messageHasCallbackData(msg.ReplyMarkup, string(data)) {
		return nil, authErr(400, "DATA_INVALID")
	}
	switch string(data) {
	case passwordResetCallbackCancel:
		return d.onCancelPasswordResetCallback(ctx, st, userID, msg)
	default:
		return nil, authErr(400, "DATA_INVALID")
	}
}

func (d *Dispatcher) onCancelPasswordResetCallback(ctx context.Context, st *database.Store, userID int64, msg *database.Message) (*tg.MessagesBotCallbackAnswer, error) {
	if u, uerr := st.GetUserByID(ctx, userID); uerr != nil || u == nil || u.Deleted {
		return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	p, found, err := st.GetUserPassword(ctx, userID)
	if err != nil {
		return nil, err
	}
	if found && p.PendingResetDate > 0 {
		p.PendingResetDate = 0
		p.ResetMessageID = 0
		if err := st.SaveUserPassword(ctx, p); err != nil {
			return nil, err
		}
	}
	if err := d.editPasswordResetCanceled(ctx, st, userID, msg.ID); err != nil {
		d.log.Warn("rpc: edit canceled password reset notice", "user_id", userID, "err", err)
	}
	ans := &tg.MessagesBotCallbackAnswer{}
	ans.SetMessage(passwordResetCanceledText)
	ans.SetAlert(true)
	return ans, nil
}

func (d *Dispatcher) applyExpiredPasswordReset(ctx context.Context, st *database.Store, userID int64, currentKey string) (bool, error) {
	return st.ApplyExpiredPasswordReset(ctx, userID, time.Now().Unix())
}

func registerPasswordResetHandlers(d *Dispatcher) {
	add := func(sym layerx.Sym, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+layerx.SymName(sym), "err", err)
		}
	}
	add(layerx.SymAccountResetPassword, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountResetPasswordRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAccountResetPassword(ctx)
	})
	add(layerx.SymAccountDeclinePasswordReset, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.AccountDeclinePasswordResetRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountDeclinePasswordReset(ctx))
	})
	add(layerx.SymMessagesGetBotCallbackAnswer, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetBotCallbackAnswerRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onMessagesGetBotCallbackAnswer(ctx, req)
	})
}
