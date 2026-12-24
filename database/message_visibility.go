package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

type messageAuthKeyCtxKey struct{}

// WithMessageAuthKey binds the current session's permanent auth key to ctx so
// message queries can hide messages that must stay invisible to that device.
func WithMessageAuthKey(ctx context.Context, keyHex string) context.Context {
	keyHex = strings.ToLower(strings.TrimSpace(keyHex))
	if keyHex == "" {
		return ctx
	}
	return context.WithValue(ctx, messageAuthKeyCtxKey{}, keyHex)
}

// MessageAuthKey returns the auth key bound by WithMessageAuthKey, if any.
func MessageAuthKey(ctx context.Context) string {
	key, _ := ctx.Value(messageAuthKeyCtxKey{}).(string)
	return strings.ToLower(strings.TrimSpace(key))
}

// messageAuthKeyFilter returns an extra SQL condition and its arguments that
// exclude messages not visible to the session auth key currently bound to ctx.
// A message with any message_auth_key_visible row is restricted to the listed
// keys; otherwise a message_auth_key_hidden row hides it from that key.
func messageAuthKeyFilter(ctx context.Context, alias string) (string, []any) {
	return messageAuthKeyFilterForKey(MessageAuthKey(ctx), alias)
}

// messageAuthKeyFilterForKey is messageAuthKeyFilter for an explicit auth key
// (e.g. per-device pushes that do not run under the device's own request ctx).
func messageAuthKeyFilterForKey(rawKey, alias string) (string, []any) {
	key := strings.ToLower(strings.TrimSpace(rawKey))
	if key == "" {
		return "", nil
	}
	return ` AND ((NOT EXISTS (SELECT 1 FROM message_auth_key_visible v WHERE v.message_id=` + alias + `.id)` +
			` AND NOT EXISTS (SELECT 1 FROM message_auth_key_hidden hk WHERE hk.auth_key_id=? AND hk.message_id=` + alias + `.id))` +
			` OR EXISTS (SELECT 1 FROM message_auth_key_visible v2 WHERE v2.message_id=` + alias + `.id AND v2.auth_key_id=?))`,
		[]any{key, key}
}

// MessageHiddenForAuthKey reports whether msgID is not visible to the auth key
// bound to ctx.
func (s *Store) MessageHiddenForAuthKey(ctx context.Context, msgID int64) (bool, error) {
	return messageInvisibleForAuthKey(ctx, s.DB, msgID, MessageAuthKey(ctx))
}

// messageInvisibleForAuthKey reports whether msgID is not visible to key: a
// message with message_auth_key_visible rows is invisible unless key is
// listed, otherwise a message_auth_key_hidden row hides it from key.
func messageInvisibleForAuthKey(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, msgID int64, key string) (bool, error) {
	if key == "" || msgID == 0 {
		return false, nil
	}
	var one int
	err := q.QueryRowContext(ctx,
		`SELECT 1 FROM message_auth_key_visible WHERE message_id=? AND auth_key_id=? LIMIT 1`,
		msgID, key).Scan(&one)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	err = q.QueryRowContext(ctx,
		`SELECT 1 FROM message_auth_key_visible WHERE message_id=? LIMIT 1`, msgID).Scan(&one)
	if err == nil {
		// restricted message, key not on the list
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	err = q.QueryRowContext(ctx,
		`SELECT 1 FROM message_auth_key_hidden WHERE auth_key_id=? AND message_id=? LIMIT 1`,
		key, msgID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// MessageVisibleAuthKeys returns the auth key ids of userID's devices that may
// see msgID. A nil slice means the message is visible to every device; a
// non-nil slice (possibly empty) restricts it to exactly those keys.
func (s *Store) MessageVisibleAuthKeys(ctx context.Context, userID, msgID int64) ([]string, error) {
	if userID == 0 || msgID == 0 {
		return nil, nil
	}
	visible, err := s.messageRestrictedKeys(ctx, "message_auth_key_visible", msgID)
	if err != nil {
		return nil, err
	}
	if visible != nil {
		return visible, nil
	}
	hidden, err := s.messageRestrictedKeys(ctx, "message_auth_key_hidden", msgID)
	if err != nil {
		return nil, err
	}
	if hidden == nil {
		return nil, nil
	}
	hiddenSet := make(map[string]struct{}, len(hidden))
	for _, k := range hidden {
		hiddenSet[k] = struct{}{}
	}
	auths, err := s.ListAuthorizations(ctx, userID, 1000)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(auths))
	for _, a := range auths {
		key := strings.ToLower(strings.TrimSpace(a.AuthKeyID))
		if key == "" {
			continue
		}
		if _, hidden := hiddenSet[key]; hidden {
			continue
		}
		out = append(out, key)
	}
	return out, nil
}

// messageRestrictedKeys returns the auth keys listed for msgID in table, or
// nil when the table has no row for the message.
func (s *Store) messageRestrictedKeys(ctx context.Context, table string, msgID int64) ([]string, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT auth_key_id FROM `+table+` WHERE message_id=?`, msgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		if key = strings.ToLower(strings.TrimSpace(key)); key != "" {
			out = append(out, key)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// CleanupOrphanMessageVisibility deletes up to limit rows per visibility table
// whose message no longer exists and is no longer referenced by any
// user_updates row. Rows referenced by the update log are kept because
// getDifference uses them to suppress new/edit/delete events for devices that
// could never see the message.
func (s *Store) CleanupOrphanMessageVisibility(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		limit = 500
	}
	var total int64
	for _, table := range []string{"message_auth_key_visible", "message_auth_key_hidden"} {
		rows, err := s.DB.QueryContext(ctx,
			`SELECT DISTINCT v.message_id FROM `+table+` v
			 LEFT JOIN messages m ON m.id=v.message_id
			 WHERE m.id IS NULL
			   AND NOT EXISTS (SELECT 1 FROM user_updates u WHERE u.message_id=v.message_id)
			 LIMIT ?`, limit)
		if err != nil {
			return total, err
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return total, err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, err
		}
		if len(ids) == 0 {
			continue
		}
		ph := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
		args := make([]any, len(ids))
		for i, id := range ids {
			args[i] = id
		}
		res, err := s.DB.ExecContext(ctx, `DELETE FROM `+table+` WHERE message_id IN (`+ph+`)`, args...)
		if err != nil {
			return total, err
		}
		if n, aerr := res.RowsAffected(); aerr == nil {
			total += n
		}
	}
	return total, nil
}

// visibleForAnyAuthorizationCond returns a SQL condition (alias must be the
// messages table alias) that is true when the message is either unrestricted or
// restricted to at least one auth key currently owned by the given user. It
// takes one argument: the user id.
func visibleForAnyAuthorizationCond(alias string) string {
	return `(NOT EXISTS (SELECT 1 FROM message_auth_key_visible v WHERE v.message_id=` + alias + `.id)` +
		` OR EXISTS (SELECT 1 FROM message_auth_key_visible v2` +
		` JOIN authorizations a ON a.auth_key_id=v2.auth_key_id AND a.user_id=?` +
		` WHERE v2.message_id=` + alias + `.id))`
}
