package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

const loginCodeNoticeTemplate = "Login code: %s. Do not give this code to anyone, even if they say they are from %s!\n\n" +
	"❗️This code can be used to log in to your %s account. We never ask it for anything else.\n\n" +
	"If you didn't request this code by trying to log in on another device, simply ignore this message."

const (
	newLoginNoticeTemplate = "New login. Dear %s, we detected a login into your account from a new device on %s.\n\n" +
		"Device: %s\nLocation: %s\n\n" +
		"If this wasn't you, you can terminate that session in Settings > Devices (or Privacy & Security > Active Sessions).\n\n" +
		"If you think that somebody logged in to your account against your will, you can enable Two-Step Verification in Privacy and Security settings."

	incompleteLoginNoticeTemplate = "Incomplete login attempt. Dear %s, we detected an attempt to log into your account from a new device on %s.\n\n" +
		"Device: %s\nLocation: %s\n\n" +
		"Nobody gained access to your chats because the login was not completed. The code was entered correctly, but no correct password was given.\n\n" +
		"If this wasn't you, you can terminate the incomplete login in Settings > Devices (or Privacy & Security > Active Sessions)."

	newLoginTimeLayout = "02/01/2006 at 15:04:05 UTC"
)

func noticeUTF16Len(s string) int {
	return len(utf16.Encode([]rune(s)))
}

func boldEntityFor(text, phrase, bold string) (tg.MessageEntityClass, bool) {
	if phrase == "" || bold == "" {
		return nil, false
	}
	idx := strings.Index(text, phrase)
	if idx < 0 {
		return nil, false
	}
	rel := strings.Index(phrase, bold)
	if rel < 0 {
		return nil, false
	}
	start := idx + rel
	return &tg.MessageEntityBold{Offset: noticeUTF16Len(text[:start]), Length: noticeUTF16Len(bold)}, true
}

// messageURLEntity returns a clickable URL entity covering phrase in text.
func messageURLEntity(text, phrase string) (tg.MessageEntityClass, bool) {
	if phrase == "" {
		return nil, false
	}
	idx := strings.Index(text, phrase)
	if idx < 0 {
		return nil, false
	}
	return &tg.MessageEntityURL{
		Offset: noticeUTF16Len(text[:idx]),
		Length: noticeUTF16Len(phrase),
	}, true
}

func messageEntitiesFor(text string, pairs [][2]string) []tg.MessageEntityClass {
	out := make([]tg.MessageEntityClass, 0, len(pairs))
	for _, p := range pairs {
		if ent, ok := boldEntityFor(text, p[0], p[1]); ok {
			out = append(out, ent)
		}
	}
	return out
}

func loginCodeNotice(name, code string) (string, []tg.MessageEntityClass) {
	text := fmt.Sprintf(loginCodeNoticeTemplate, code, name, name)
	ents := messageEntitiesFor(text, [][2]string{
		{"Login code:", "Login code:"},
		{"Do not give", "not"},
	})
	return text, ents
}

func newLoginDeviceLabel(a database.Authorization) string {
	app := ""
	if a.APID != 0 {
		app = mtp.DeviceInfo{APID: int32(a.APID)}.ClientAppName()
	}
	if app == "" {
		app = a.Platform
	}
	parts := make([]string, 0, 4)
	for _, v := range []string{
		sanitizeAuthorizationText(app, 64),
		sanitizeAuthorizationText(a.AppVersion, 64),
		sanitizeAuthorizationText(a.DeviceModel, 128),
		sanitizeAuthorizationText(a.SystemVersion, 64),
	} {
		if v != "" {
			parts = append(parts, v)
		}
	}
	if len(parts) == 0 {
		return authorizationLocationUnknown
	}
	return strings.Join(parts, ", ")
}

func (d *Dispatcher) newLoginLocationLabel(ip string) string {
	country, region := d.authorizationLocation(ip)
	parts := make([]string, 0, 2)
	for _, v := range []string{strings.TrimSpace(region), strings.TrimSpace(country)} {
		if v != "" {
			parts = append(parts, v)
		}
	}
	if len(parts) == 0 {
		return authorizationLocationUnknown
	}
	return strings.Join(parts, ", ")
}

func newLoginDisplayName(u *database.User) string {
	if name := strings.TrimSpace(u.Username); name != "" {
		return name
	}
	if name := strings.TrimSpace(strings.TrimSpace(u.FirstName) + " " + strings.TrimSpace(u.LastName)); name != "" {
		return name
	}
	return "user"
}

func (d *Dispatcher) newLoginNotice(u *database.User, a database.Authorization, now time.Time) (string, []tg.MessageEntityClass) {
	text := fmt.Sprintf(newLoginNoticeTemplate,
		newLoginDisplayName(u),
		now.UTC().Format(newLoginTimeLayout),
		newLoginDeviceLabel(a),
		d.newLoginLocationLabel(a.IP),
	)
	ents := messageEntitiesFor(text, [][2]string{
		{"New login.", "New login."},
		{"Settings > Devices", "Settings > Devices"},
		{"Privacy & Security > Active Sessions", "Privacy & Security > Active Sessions"},
	})
	return text, ents
}

func (d *Dispatcher) ensureOfficialUser(ctx context.Context, st *database.Store) error {
	if _, err := st.GetUserByID(ctx, OfficialUserID); err == nil {
		return nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	accessHash, err := officialRandomInt64()
	if err != nil {
		return err
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT IGNORE INTO users (id, phone, first_name, access_hash) VALUES (?,?,?,?)`,
		OfficialUserID, officialPhone, officialFirstName, accessHash); err != nil {
		return err
	}
	if _, err := st.GetUserByID(ctx, OfficialUserID); err != nil {
		return err
	}
	return nil
}

// sendOfficialMessage stores a private message from the 777000 service account
// and pushes it. When visibleFor is non-nil the message is restricted to those
// auth keys and pushed only to them; every other device (including future
// logins) never sees it. When visibleFor is nil it is visible to all devices.
func (d *Dispatcher) sendOfficialMessage(ctx context.Context, st *database.Store, toID int64, text string,
	ents []tg.MessageEntityClass, visibleFor []string) (*database.Message, int, error) {
	return d.sendOfficialMessageWithMarkup(ctx, st, toID, text, ents, nil, visibleFor)
}

func (d *Dispatcher) sendOfficialMessageWithMarkup(ctx context.Context, st *database.Store, toID int64, text string,
	ents []tg.MessageEntityClass, markup []byte, visibleFor []string) (*database.Message, int, error) {
	if err := d.ensureOfficialUser(ctx, st); err != nil {
		return nil, 0, err
	}
	raw, err := encodeMessageEntities(ents)
	if err != nil {
		return nil, 0, err
	}
	var keys []string
	if visibleFor != nil {
		keys = make([]string, 0, len(visibleFor))
		for _, k := range visibleFor {
			if k = normalizeKeyHex(k); k != "" {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			// Restricted to nobody: do not store a message that would be
			// unrestricted (VisibleForAuthKeys with no rows means visible to all).
			return nil, 0, nil
		}
	}
	res, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID:             OfficialUserID,
		ToID:               toID,
		Text:               text,
		Date:               int(time.Now().Unix()),
		Entities:           raw,
		ReplyMarkup:        markup,
		VisibleForAuthKeys: keys,
	})
	if err != nil {
		return nil, 0, err
	}
	msg := res.Message
	d.history.invalidate(OfficialUserID, toID)
	d.history.invalidate(toID, OfficialUserID)
	d.dialogs.invalidate(OfficialUserID)
	d.dialogs.invalidate(toID)

	upd, ok := d.messagePushUpdates(ctx, st, msg, toID, res.PeerPts)
	if !ok {
		return msg, res.PeerPts, nil
	}
	if visibleFor != nil {
		// Restricted message must never reach any device outside the list.
		if len(keys) > 0 && d.pushKeys != nil {
			d.pushKeys(toID, keys, upd)
		}
		return msg, res.PeerPts, nil
	}
	d.pushToUserAsync(toID, upd)
	return msg, res.PeerPts, nil
}

func (d *Dispatcher) sendLoginCodeNotice(ctx context.Context, st *database.Store, userID int64, code string) error {
	text, ents := loginCodeNotice(officialDisplayName(ctx, st), code)
	_, _, err := d.sendOfficialMessage(ctx, st, userID, text, ents, nil)
	return err
}

// sendIncompleteLoginNotice informs the account's other already-authorized
// devices that a login entered the correct code but stopped at the 2FA
// password step. The incomplete login stays listed in the device list until
// it is terminated or expires.
func (d *Dispatcher) sendIncompleteLoginNotice(ctx context.Context, st *database.Store, u *database.User, a database.Authorization) error {
	key := normalizeKeyHex(a.AuthKeyID)
	if u == nil || key == "" {
		return nil
	}
	auths, err := st.ListAuthorizations(ctx, u.ID, 1000)
	if err != nil {
		return err
	}
	visible := make([]string, 0, len(auths))
	for _, other := range auths {
		if otherKey := normalizeKeyHex(other.AuthKeyID); otherKey != "" && otherKey != key && !other.PasswordPending {
			visible = append(visible, otherKey)
		}
	}
	if len(visible) == 0 {
		return nil
	}
	// Claim the per-incomplete-login notice slot only when there is at least
	// one device to notify, so logout/expiry paths share one dedupe rule.
	if st.Redis != nil {
		noticeTTL := database.PendingAuthorizationTTL + time.Hour
		ok, rerr := st.Redis.SetNX(ctx, "auth:incomplete_login_notice:"+key, "1", noticeTTL).Result()
		if rerr != nil {
			d.log.Warn("rpc: claim incomplete login notice", "err", rerr)
		} else if !ok {
			return nil
		}
	}
	at := a.CreatedAt
	if at.IsZero() {
		at = time.Now()
	}
	text := fmt.Sprintf(incompleteLoginNoticeTemplate,
		newLoginDisplayName(u),
		at.UTC().Format(newLoginTimeLayout),
		newLoginDeviceLabel(a),
		d.newLoginLocationLabel(a.IP),
	)
	ents := messageEntitiesFor(text, [][2]string{
		{"Incomplete login attempt.", "Incomplete login attempt."},
		{"Settings > Devices", "Settings > Devices"},
		{"Privacy & Security > Active Sessions", "Privacy & Security > Active Sessions"},
	})
	_, _, err = d.sendOfficialMessage(ctx, st, u.ID, text, ents, visible)
	return err
}

func (d *Dispatcher) sendNewLoginNotice(ctx context.Context, st *database.Store, u *database.User, a database.Authorization) error {
	key := normalizeKeyHex(a.AuthKeyID)
	if u == nil || key == "" {
		return nil
	}
	auths, err := st.ListAuthorizations(ctx, u.ID, 1000)
	if err != nil {
		return err
	}
	// Only devices already authorized before this login may see the notice;
	// the device that just logged in and every later device are excluded.
	visible := make([]string, 0, len(auths))
	for _, other := range auths {
		if otherKey := normalizeKeyHex(other.AuthKeyID); otherKey != "" && otherKey != key && !other.PasswordPending {
			visible = append(visible, otherKey)
		}
	}
	if len(visible) == 0 {
		return nil
	}
	text, ents := d.newLoginNotice(u, a, time.Now())
	_, _, err = d.sendOfficialMessage(ctx, st, u.ID, text, ents, visible)
	return err
}
