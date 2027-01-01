package rpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// Account deletion (account.deleteAccount) follows the official 2FA decision:
// a valid SRP proof or an account without 2FA deletes immediately; otherwise an
// account whose password is older than seven days and which was active during
// the last seven days gets a cancellable seven-day window, confirmed through a
// tg://confirmphone link sent by 777000 and cancelled via SMS code
// (account.sendConfirmPhoneCode + account.confirmPhone).

const (
	accountDeletionDelay        = 7 * 24 * time.Hour
	accountResetRequestTemplate = "IMPORTANT. Request to reset account.\n\n" +
		"Dear %s, we received a request to delete your %s account from your number %s. If this wasn't you and you don't want to reset your account, please click this link to cancel the deletion process:\n%s\n\n" +
		"You have 7 days to cancel deletion using the link above. If you don't cancel the process within this period, your chats, media, and contacts will be deleted, and your 2-Step Verification password will be reset.\n\n" +
		"Note: If you no longer have access to the phone number connected to your account, please go to %s Settings and change your phone number.\n\n" +
		"All the best,\n%s"
)

func deletionSourceForReason(reason string) database.AccountDeletionSource {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "forgot password":
		return database.AccountDeletionForgotPassword
	case "decline tos update":
		return database.AccountDeletionTOSDecline
	default:
		return database.AccountDeletionManual
	}
}

func accountDeletionErr(err error) error {
	switch {
	case errors.Is(err, errSRPHashInvalid), errors.Is(err, errSRPIDInvalid), errors.Is(err, errSRPPasswordChanged):
		return passwordErr(err)
	case errors.Is(err, database.ErrAccountDeletionHashInvalid):
		return authErr(400, "HASH_INVALID")
	case errors.Is(err, database.ErrAccountDeletionForbidden):
		return authErr(400, "BAD_REQUEST")
	case errors.Is(err, database.ErrAccountDeleted):
		return authErr(401, "AUTH_KEY_UNREGISTERED")
	default:
		return authErr(500, "INTERNAL")
	}
}

func newAccountDeletionToken() (string, error) {
	raw, err := randomBytes(32)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func accountDeletionDigest(raw string) ([32]byte, error) {
	raw = strings.TrimSpace(raw)
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != 32 {
		return [32]byte{}, database.ErrAccountDeletionHashInvalid
	}
	return database.ConfirmPhoneDigest(raw), nil
}

type accountDeleteOutcome struct {
	delayed bool
	wait    int64
}

// finishDeletedAccountAuthorizations closes every revoked session. The current
// session's connection is closed after a short delay so the response still
// reaches the client.
func (d *Dispatcher) finishDeletedAccountAuthorizations(revoked []database.Authorization, currentKey string) {
	for _, a := range revoked {
		d.onAuthorizationRevoked(context.Background(), a, normalizeKeyHex(a.AuthKeyID) != currentKey)
	}
}

// deleteAccountService implements the official 2FA deletion decision. A
// supplied and valid SRP proof always deletes immediately. Without a proof, an
// account whose password is older than seven days and which was active during
// the last seven days gets a cancellable seven-day window; all other cases
// delete immediately.
func (d *Dispatcher) deleteAccountService(ctx context.Context, st *database.Store, ident passwordFlowIdentity,
	reason string, check passwordCheck, now time.Time) (accountDeleteOutcome, error) {
	reason = strings.TrimSpace(reason)
	if utf8.RuneCountInString(reason) > 1024 {
		return accountDeleteOutcome{}, database.ErrAccountDeletionForbidden
	}
	snap, found, err := st.AccountDeletionSnapshot(ctx, ident.UserID)
	if err != nil {
		return accountDeleteOutcome{}, err
	}
	if !found {
		return accountDeleteOutcome{}, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	if snap.Deleted {
		return accountDeleteOutcome{}, nil
	}
	if ident.UserID == OfficialUserID {
		return accountDeleteOutcome{}, database.ErrAccountDeletionForbidden
	}
	if !check.Empty {
		if !snap.HasPassword {
			return accountDeleteOutcome{}, errSRPHashInvalid
		}
		p, _, err := st.GetUserPassword(ctx, ident.UserID)
		if err != nil {
			return accountDeleteOutcome{}, err
		}
		if err := checkSRP(p, check); err != nil {
			return accountDeleteOutcome{}, err
		}
		if err := d.executeAccountDeletionNow(ctx, st, ident, deletionSourceForReason(reason), reason, now); err != nil {
			return accountDeleteOutcome{}, err
		}
		return accountDeleteOutcome{}, nil
	}
	if !snap.HasPassword {
		if err := d.executeAccountDeletionNow(ctx, st, ident, deletionSourceForReason(reason), reason, now); err != nil {
			return accountDeleteOutcome{}, err
		}
		return accountDeleteOutcome{}, nil
	}
	// A password_pending login session has not proven the 2FA password: the
	// "Reset account" action from the 2FA login screen must always go through
	// the cancellable seven-day window instead of deleting the account at once.
	// The password-age/activity matrix only applies to fully authorized sessions.
	if !ident.Pending {
		lastActive := snap.User.CreatedAt.Unix()
		if snap.User.LastSeenAt > lastActive {
			lastActive = snap.User.LastSeenAt
		}
		// Ongoing RPC activity touches authorizations.active_at even when the
		// user never sends account.updateStatus(offline=false); include it so a
		// continuously connected user is not treated as inactive.
		if auths, aerr := st.ListAuthorizations(ctx, ident.UserID, 1000); aerr == nil {
			for _, a := range auths {
				if t := a.ActiveAt.Unix(); t > lastActive {
					lastActive = t
				}
			}
		}
		passwordOldEnough := !snap.PasswordUpdatedAt.IsZero() && !snap.PasswordUpdatedAt.After(now.Add(-accountDeletionDelay))
		recentlyActive := lastActive > 0 && lastActive >= now.Add(-accountDeletionDelay).Unix()
		if !recentlyActive && d.liveConn != nil && d.liveConn(ident.UserID) {
			recentlyActive = true
		}
		if !passwordOldEnough || !recentlyActive {
			if err := d.executeAccountDeletionNow(ctx, st, ident, deletionSourceForReason(reason), reason, now); err != nil {
				return accountDeleteOutcome{}, err
			}
			return accountDeleteOutcome{}, nil
		}
	}
	if snap.Pending != nil {
		if now.Unix() >= snap.Pending.ExecuteAt {
			// The 7-day wait elapsed: a fresh deleteAccount request now
			// performs the deletion (no background auto-delete).
			if err := d.executePendingAccountDeletion(ctx, st, ident, snap.Pending.ID, deletionSourceForReason(reason), reason, now); err != nil {
				return accountDeleteOutcome{}, err
			}
			return accountDeleteOutcome{}, nil
		}
		wait := snap.Pending.ExecuteAt - now.Unix()
		if wait < 1 {
			wait = 1
		}
		return accountDeleteOutcome{delayed: true, wait: wait}, nil
	}
	token, err := newAccountDeletionToken()
	if err != nil {
		return accountDeleteOutcome{}, err
	}
	executeAt := now.Add(accountDeletionDelay)
	req, created, err := st.ScheduleAccountDeletion(ctx, database.ScheduleAccountDeletion{
		UserID:             ident.UserID,
		RequesterAuthKeyID: ident.KeyHex,
		Reason:             reason,
		ConfirmHashDigest:  database.ConfirmPhoneDigest(token),
		RequestedAt:        now.Unix(),
		ExecuteAt:          executeAt.Unix(),
	})
	if err != nil {
		return accountDeleteOutcome{}, err
	}
	if !created {
		wait := req.ExecuteAt - now.Unix()
		if wait < 1 {
			wait = 1
		}
		return accountDeleteOutcome{delayed: true, wait: wait}, nil
	}
	name := officialDisplayName(ctx, st)
	link := fmt.Sprintf("%s/confirmphone?phone=%s&hash=%s",
		linkBase(), url.QueryEscape(snap.User.Phone), url.QueryEscape(token))
	text := fmt.Sprintf(accountResetRequestTemplate,
		newLoginDisplayName(&snap.User),
		name,
		snap.User.Phone,
		link,
		name,
		name,
	)
	ents := messageEntitiesFor(text, [][2]string{
		{"IMPORTANT. Request to reset account.", "IMPORTANT. Request to reset account."},
	})
	if ent, ok := messageURLEntity(text, link); ok {
		ents = append(ents, ent)
	}
	msg, _, err := d.sendOfficialMessage(ctx, st, ident.UserID, text, ents, nil)
	if err != nil {
		d.log.Error("rpc: send account deletion confirmation message", "user_id", ident.UserID, "err", err)
		if aerr := st.AbandonAccountDeletion(ctx, req.ID); aerr != nil {
			d.log.Warn("rpc: abandon account deletion request", "request_id", req.ID, "err", aerr)
		}
		return accountDeleteOutcome{}, authErr(500, "INTERNAL")
	}
	if msg != nil {
		if err := st.SetAccountDeletionMessage(ctx, req.ID, msg.ID); err != nil {
			d.log.Warn("rpc: record account deletion message", "request_id", req.ID, "err", err)
		}
	}
	wait := executeAt.Unix() - now.Unix()
	if wait < 1 {
		wait = 1
	}
	return accountDeleteOutcome{delayed: true, wait: wait}, nil
}

func (d *Dispatcher) executeAccountDeletionNow(ctx context.Context, st *database.Store, ident passwordFlowIdentity,
	source database.AccountDeletionSource, reason string, now time.Time) error {
	res, err := st.ExecuteAccountDeletion(ctx, ident.UserID, source, reason, now.Unix())
	if err != nil {
		return err
	}
	if res.Changed {
		d.finishDeletedAccountAuthorizations(res.RevokedAuthorizations, ident.KeyHex)
		d.invalidateDeletedAccountCaches(ident.UserID)
	}
	return nil
}

func (d *Dispatcher) executePendingAccountDeletion(ctx context.Context, st *database.Store, ident passwordFlowIdentity, requestID int64, source database.AccountDeletionSource, reason string, now time.Time) error {
	res, err := st.ExecutePendingAccountDeletion(ctx, ident.UserID, requestID, source, reason, now.Unix())
	if err != nil {
		return err
	}
	if !res.Changed {
		return authErr(400, "HASH_INVALID")
	}
	d.finishDeletedAccountAuthorizations(res.RevokedAuthorizations, ident.KeyHex)
	d.invalidateDeletedAccountCaches(ident.UserID)
	return nil
}

// invalidateDeletedAccountCaches drops cached views that referenced the
// deleted account: its own history/dialogs/photos, the 777000 conversation
// both ways, and other users' contact/privacy projections.
func (d *Dispatcher) invalidateDeletedAccountCaches(userID int64) {
	d.history.invalidate(userID, OfficialUserID)
	d.history.invalidate(OfficialUserID, userID)
	d.dialogs.invalidate(userID)
	d.dialogs.invalidate(OfficialUserID)
	d.userPhotos.invalidate(userID)
	if d.pins != nil {
		d.pins.invalidateAll()
	}
	if d.contacts != nil {
		d.contacts.invalidateAll()
	}
	if d.privacy != nil {
		d.privacy.invalidateAll()
	}
}

func (d *Dispatcher) onAccountDeleteAccount(ctx context.Context, req *tg.AccountDeleteAccountRequest) (bool, error) {
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	ident, err := d.passwordFlowIdentity(ctx, st)
	if err != nil {
		return false, err
	}
	check := passwordCheckFromTL(req.Password)
	outcome, err := d.deleteAccountService(ctx, st, ident, req.Reason, check, time.Now().UTC())
	if err != nil {
		return false, accountDeletionErr(err)
	}
	if outcome.delayed {
		wait := outcome.wait
		if wait < 1 {
			wait = 1
		}
		return false, authErr(420, fmt.Sprintf("2FA_CONFIRM_WAIT_%d", wait))
	}
	return true, nil
}

func randomConfirmPhoneHash() (string, error) {
	var hb [16]byte
	if _, err := rand.Read(hb[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(hb[:]), nil
}

func (d *Dispatcher) issueConfirmPhoneCode(ctx context.Context, st *database.Store,
	userID int64, keyHex, phone string, digest [32]byte) (code, hash string, err error) {
	delivery := d.currentSMSDelivery(ctx)
	code, err = database.GenerateEmailCode(delivery == smsDeliveryTest)
	if err != nil {
		return "", "", err
	}
	hash, err = randomConfirmPhoneHash()
	if err != nil {
		return "", "", err
	}
	rec := database.ConfirmPhoneCode{
		Code: code, UserID: userID, AuthKeyID: keyHex, Phone: phone,
		DigestHex: hex.EncodeToString(digest[:]),
	}
	if err := st.SaveConfirmPhoneCode(ctx, hash, rec, database.ConfirmPhoneCodeTTL); err != nil {
		return "", "", err
	}
	delivery.logCode(d.log, "confirm phone", code, false)
	return code, hash, nil
}

func (d *Dispatcher) onAccountSendConfirmPhoneCode(ctx context.Context, req *tg.AccountSendConfirmPhoneCodeRequest) (*tg.AuthSentCode, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	digest, err := accountDeletionDigest(req.Hash)
	if err != nil {
		return nil, accountDeletionErr(err)
	}
	if _, found, err := st.PendingAccountDeletionByHash(ctx, userID, digest); err != nil {
		return nil, authErr(500, "INTERNAL")
	} else if !found {
		return nil, authErr(400, "HASH_INVALID")
	}
	u, err := st.GetUserByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if u == nil || u.Deleted || u.Phone == "" {
		return nil, authErr(400, "HASH_INVALID")
	}
	phone, ok := normalizePhone(u.Phone)
	if !ok {
		return nil, authErr(400, "HASH_INVALID")
	}
	keyHex := d.sessionIdentityKey(ctx)
	if keyHex == "" {
		return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	ip := ""
	if sess := rpcSession(ctx); sess != nil {
		ip = sess.LastIP()
	}
	if err := st.AllowConfirmPhoneCode(ctx, userID, ip); err != nil {
		if errors.Is(err, database.ErrSendCodeFlood) {
			return nil, authErr(429, "FLOOD_WAIT_60")
		}
		d.log.Error("rpc: limit confirm phone code", "user_id", userID, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	code, hash, err := d.issueConfirmPhoneCode(ctx, st, userID, keyHex, phone, digest)
	if err != nil {
		d.log.Warn("rpc: issue confirm phone code", "user_id", userID, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	out := &tg.AuthSentCode{
		Type:          &tg.AuthSentCodeTypeSMS{Length: len(code)},
		PhoneCodeHash: hash,
	}
	out.SetNextType(&tg.AuthCodeTypeSMS{})
	out.SetTimeout(60)
	return out, nil
}

func (d *Dispatcher) onAccountConfirmPhone(ctx context.Context, req *tg.AccountConfirmPhoneRequest) (bool, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return false, err
	}
	st, err := authStore(d)
	if err != nil {
		return false, err
	}
	hash := strings.TrimSpace(req.PhoneCodeHash)
	code := strings.TrimSpace(req.PhoneCode)
	if code == "" {
		return false, authErr(400, "PHONE_CODE_EMPTY")
	}
	if hash == "" {
		return false, authErr(400, "CODE_HASH_INVALID")
	}
	keyHex := d.sessionIdentityKey(ctx)
	if keyHex == "" {
		return false, authErr(401, "AUTH_KEY_UNREGISTERED")
	}
	u, err := st.GetUserByID(ctx, userID)
	if err != nil {
		return false, err
	}
	if u == nil || u.Deleted || u.Phone == "" {
		return false, authErr(400, "CODE_HASH_INVALID")
	}
	phone, ok := normalizePhone(u.Phone)
	if !ok {
		return false, authErr(400, "CODE_HASH_INVALID")
	}
	rec, raw, found, err := st.GetConfirmPhoneCode(ctx, hash)
	if err != nil {
		return false, authErr(500, "INTERNAL")
	}
	if !found {
		return false, authErr(400, "CODE_HASH_INVALID")
	}
	if rec.UserID != userID || rec.AuthKeyID != keyHex || rec.Phone != phone {
		return false, authErr(400, "CODE_HASH_INVALID")
	}
	if err := st.VerifyConfirmPhoneCode(ctx, hash, raw, rec.Code, code); err != nil {
		switch {
		case errors.Is(err, database.ErrCodeNotFound):
			return false, authErr(400, "CODE_HASH_INVALID")
		case errors.Is(err, database.ErrCodeMismatch), errors.Is(err, database.ErrCodeTooManyAttempts):
			return false, authErr(400, "PHONE_CODE_INVALID")
		default:
			return false, authErr(500, "INTERNAL")
		}
	}
	digestBytes, err := hex.DecodeString(rec.DigestHex)
	if err != nil || len(digestBytes) != 32 {
		return false, authErr(400, "PHONE_CODE_INVALID")
	}
	var digest [32]byte
	copy(digest[:], digestBytes)
	cancelled, revoked, err := st.CancelAccountDeletion(ctx, userID, digest, time.Now().UTC().Unix())
	if err != nil {
		if errors.Is(err, database.ErrAccountDeletionHashInvalid) {
			return false, authErr(400, "HASH_INVALID")
		}
		return false, authErr(500, "INTERNAL")
	}
	if cancelled.MessageID > 0 {
		if err := d.editOfficialCanceled(ctx, st, userID, cancelled.MessageID, true); err != nil {
			d.log.Warn("rpc: edit canceled account reset notice", "user_id", userID, "err", err)
		}
	}
	d.finishDeletedAccountAuthorizations(revoked, keyHex)
	return true, nil
}

// tryResendConfirmPhoneCode handles auth.resendCode when the hash belongs to a
// live confirmphone code of the current authorized user and auth key.
func (d *Dispatcher) tryResendConfirmPhoneCode(ctx context.Context, st *database.Store, req *tg.AuthResendCodeRequest) (bool, layerx.Out, error) {
	sess := rpcSession(ctx)
	if sess == nil || sess.UserID() == 0 {
		return false, nil, nil
	}
	keyHex := d.sessionIdentityKey(ctx)
	if keyHex == "" {
		return false, nil, nil
	}
	rec, _, found, err := st.GetConfirmPhoneCode(ctx, req.PhoneCodeHash)
	if err != nil || !found || rec.UserID != sess.UserID() || rec.AuthKeyID != keyHex {
		return false, nil, nil
	}
	phone, ok := normalizePhone(req.PhoneNumber)
	if !ok || rec.Phone != phone {
		return true, nil, authErr(400, "PHONE_CODE_INVALID")
	}
	ip := ""
	if sess != nil {
		ip = sess.LastIP()
	}
	if err := st.AllowResendCode(ctx, phone, ip); err != nil {
		if errors.Is(err, database.ErrSendCodeFlood) {
			return true, nil, authErr(429, "FLOOD_WAIT_60")
		}
		return true, nil, authErr(500, "INTERNAL")
	}
	if err := st.AllowConfirmPhoneCode(ctx, rec.UserID, ip); err != nil {
		_ = st.ReleaseResendCode(ctx, phone, ip)
		if errors.Is(err, database.ErrSendCodeFlood) {
			return true, nil, authErr(429, "FLOOD_WAIT_60")
		}
		d.log.Error("rpc: limit confirm phone resend", "user_id", rec.UserID, "err", err)
		return true, nil, authErr(500, "INTERNAL")
	}
	delivery := d.currentSMSDelivery(ctx)
	code, err := database.GenerateEmailCode(delivery == smsDeliveryTest)
	if err != nil {
		_ = st.ReleaseResendCode(ctx, phone, ip)
		return true, nil, authErr(500, "INTERNAL")
	}
	rec.Code = code
	rotated, err := st.RotateConfirmPhoneCode(ctx, req.PhoneCodeHash, rec, database.ConfirmPhoneCodeTTL)
	if err != nil {
		_ = st.ReleaseResendCode(ctx, phone, ip)
		return true, nil, authErr(500, "INTERNAL")
	}
	if !rotated {
		_ = st.ReleaseResendCode(ctx, phone, ip)
		return true, nil, errPhoneCodeExpired()
	}
	delivery.logCode(d.log, "confirm phone", code, true)
	out := &tg.AuthSentCode{
		Type:          &tg.AuthSentCodeTypeSMS{Length: len(code)},
		PhoneCodeHash: req.PhoneCodeHash,
	}
	out.SetNextType(&tg.AuthCodeTypeSMS{})
	out.SetTimeout(60)
	return true, out, nil
}

// tryCancelConfirmPhoneCode handles auth.cancelCode for a live confirmphone code
// of the current authorized user and auth key.
func (d *Dispatcher) tryCancelConfirmPhoneCode(ctx context.Context, st *database.Store, req *tg.AuthCancelCodeRequest) (bool, error) {
	sess := rpcSession(ctx)
	if sess == nil || sess.UserID() == 0 {
		return false, nil
	}
	keyHex := d.sessionIdentityKey(ctx)
	if keyHex == "" {
		return false, nil
	}
	rec, _, found, err := st.GetConfirmPhoneCode(ctx, req.PhoneCodeHash)
	if err != nil || !found || rec.UserID != sess.UserID() || rec.AuthKeyID != keyHex {
		return false, nil
	}
	phone, ok := normalizePhone(req.PhoneNumber)
	if !ok || rec.Phone != phone {
		return true, authErr(400, "PHONE_CODE_INVALID")
	}
	if err := st.CancelConfirmPhoneCode(ctx, req.PhoneCodeHash); err != nil {
		if errors.Is(err, database.ErrCodeNotFound) {
			return true, errPhoneCodeExpired()
		}
		return true, authErr(500, "INTERNAL")
	}
	return true, nil
}

func registerAccountDeletionHandlers(d *Dispatcher) {
	add := func(sym layerx.Sym, fn func(context.Context, *layerx.Mark) (layerx.Out, error)) {
		if err := d.table.Add(sym, fn); err != nil {
			d.log.Warn("rpc: register "+layerx.SymName(sym), "err", err)
		}
	}
	add(layerx.SymAccountDeleteAccount, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountDeleteAccountRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountDeleteAccount(ctx, req))
	})
	add(layerx.SymAccountSendConfirmPhoneCode, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSendConfirmPhoneCodeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onAccountSendConfirmPhoneCode(ctx, req)
	})
	add(layerx.SymAccountConfirmPhone, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountConfirmPhoneRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return boolOut(d.onAccountConfirmPhone(ctx, req))
	})
}
