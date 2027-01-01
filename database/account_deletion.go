package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrAccountDeleted             = errors.New("account deleted")
	ErrAccountDeletionForbidden   = errors.New("account deletion forbidden")
	ErrAccountDeletionHashInvalid = errors.New("account deletion hash invalid")
)

// audit reason attached to a tombstone.
type AccountDeletionSource string

const (
	AccountDeletionManual               AccountDeletionSource = "manual"
	AccountDeletionForgotPassword       AccountDeletionSource = "forgot_password"
	AccountDeletionTOSDecline           AccountDeletionSource = "tos_decline"
	AccountDeletionPasswordResetExpiry  AccountDeletionSource = "password_reset_expiry"
	AccountDeletionPendingRequestExpiry AccountDeletionSource = "pending_request_expiry"
)

// delete.Account
type AccountDeletionRequest struct {
	ID                 int64
	UserID             int64
	RequesterAuthKeyID string
	State              string
	Reason             string
	ConfirmHashDigest  [32]byte
	RequestedAt        int64
	ExecuteAt          int64
	CompletedAt        int64
	MessageID          int64
}

// AccountDeletionSnapshot carries the facts used by the deletion delay rule.
type AccountDeletionSnapshot struct {
	User              User
	Deleted           bool
	HasPassword       bool
	PasswordUpdatedAt time.Time
	Pending           *AccountDeletionRequest
}

// ScheduleAccountDeletion inserts a pending seven-day deletion request.
type ScheduleAccountDeletion struct {
	UserID             int64
	RequesterAuthKeyID string
	Reason             string
	ConfirmHashDigest  [32]byte
	RequestedAt        int64
	ExecuteAt          int64
}

// AccountDeletionResult is the outcome of executing a tombstone boundary.
type AccountDeletionResult struct {
	User                  *User
	Changed               bool
	RevokedAuthorizations []Authorization
}

// AccountDeletionCandidate is a due pending deletion request.
type AccountDeletionCandidate struct {
	UserID    int64
	RequestID int64
	Source    AccountDeletionSource
	DueAt     int64
}

const accountDeletionRequestColumns = `id, user_id, requester_auth_key_id, state, reason,
	confirm_hash_digest, requested_at, execute_at, completed_at, message_id`

func scanAccountDeletionRequest(row interface{ Scan(...any) error }) (AccountDeletionRequest, error) {
	var r AccountDeletionRequest
	var digest []byte
	if err := row.Scan(&r.ID, &r.UserID, &r.RequesterAuthKeyID, &r.State, &r.Reason,
		&digest, &r.RequestedAt, &r.ExecuteAt, &r.CompletedAt, &r.MessageID); err != nil {
		return AccountDeletionRequest{}, err
	}
	if len(digest) == len(r.ConfirmHashDigest) {
		copy(r.ConfirmHashDigest[:], digest)
	}
	return r, nil
}

func pendingAccountDeletionQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, userID int64, digest []byte, forUpdate bool) (AccountDeletionRequest, bool, error) {
	query := `SELECT ` + accountDeletionRequestColumns + `
		FROM account_deletion_requests WHERE user_id=? AND state='pending'`
	args := []any{userID}
	if digest != nil {
		query += ` AND confirm_hash_digest=?`
		args = append(args, digest)
	}
	if forUpdate {
		query += ` FOR UPDATE`
	} else {
		query += ` ORDER BY id LIMIT 1`
	}
	r, err := scanAccountDeletionRequest(q.QueryRowContext(ctx, query, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return AccountDeletionRequest{}, false, nil
	}
	if err != nil {
		return AccountDeletionRequest{}, false, fmt.Errorf("load pending account deletion: %w", err)
	}
	return r, true, nil
}

// AccountDeletionSnapshot loads the user, 2FA facts and any pending deletion.
func (s *Store) AccountDeletionSnapshot(ctx context.Context, userID int64) (AccountDeletionSnapshot, bool, error) {
	if userID <= 0 {
		return AccountDeletionSnapshot{}, false, nil
	}
	var (
		snap        AccountDeletionSnapshot
		deletedAt   int64
		hasPassword int
		passwordAt  int64
	)
	err := s.DB.QueryRowContext(ctx, `
		SELECT u.id, u.phone, COALESCE(u.username,''), u.access_hash, u.first_name, u.last_name,
			u.bio, u.birthday_day, u.birthday_month, u.birthday_year, u.profile_photo_id,
			u.profile_photo_dc, u.profile_photo_thumb, u.last_seen_at, u.created_at, u.premium,
			u.deleted_at,
			EXISTS(SELECT 1 FROM user_passwords p WHERE p.user_id=u.id AND p.has_password=1),
			COALESCE((SELECT p.password_changed_at FROM user_passwords p WHERE p.user_id=u.id), 0)
		FROM users u WHERE u.id=?`, userID).Scan(
		&snap.User.ID, &snap.User.Phone, &snap.User.Username, &snap.User.AccessHash,
		&snap.User.FirstName, &snap.User.LastName, &snap.User.Bio, &snap.User.BirthdayDay,
		&snap.User.BirthdayMonth, &snap.User.BirthdayYear, &snap.User.ProfilePhotoID,
		&snap.User.ProfilePhotoDC, &snap.User.ProfilePhotoThumb, &snap.User.LastSeenAt,
		&snap.User.CreatedAt, &snap.User.Premium, &deletedAt, &hasPassword, &passwordAt)
	if errors.Is(err, sql.ErrNoRows) {
		return AccountDeletionSnapshot{}, false, nil
	}
	if err != nil {
		return AccountDeletionSnapshot{}, false, fmt.Errorf("load account deletion snapshot: %w", err)
	}
	snap.Deleted = deletedAt > 0
	snap.HasPassword = hasPassword != 0
	// A password that predates password_changed_at tracking falls back to the
	// account creation time, matching the official deletion delay rule.
	if passwordAt > 0 {
		snap.PasswordUpdatedAt = time.Unix(passwordAt, 0).UTC()
	} else {
		snap.PasswordUpdatedAt = snap.User.CreatedAt
	}
	pending, ok, err := pendingAccountDeletionQuery(ctx, s.DB, userID, nil, false)
	if err != nil {
		return AccountDeletionSnapshot{}, false, err
	}
	if ok {
		snap.Pending = &pending
	}
	return snap, true, nil
}

// ScheduleAccountDeletion inserts a pending deletion request. When one is
// already pending it returns it with created=false.
func (s *Store) ScheduleAccountDeletion(ctx context.Context, req ScheduleAccountDeletion) (AccountDeletionRequest, bool, error) {
	if req.UserID <= 0 || req.RequestedAt == 0 || req.ExecuteAt <= req.RequestedAt {
		return AccountDeletionRequest{}, false, ErrAccountDeletionForbidden
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return AccountDeletionRequest{}, false, err
	}
	defer tx.Rollback()

	var deletedAt int64
	if err := tx.QueryRowContext(ctx,
		`SELECT deleted_at FROM users WHERE id=? FOR UPDATE`, req.UserID).Scan(&deletedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AccountDeletionRequest{}, false, sql.ErrNoRows
		}
		return AccountDeletionRequest{}, false, err
	}
	if deletedAt > 0 {
		return AccountDeletionRequest{}, false, ErrAccountDeleted
	}
	if existing, ok, err := pendingAccountDeletionQuery(ctx, tx, req.UserID, nil, true); err != nil {
		return AccountDeletionRequest{}, false, err
	} else if ok {
		if err := tx.Commit(); err != nil {
			return AccountDeletionRequest{}, false, err
		}
		return existing, false, nil
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO account_deletion_requests
			(user_id, requester_auth_key_id, state, reason, confirm_hash_digest, requested_at, execute_at)
		VALUES (?,?,'pending',?,?,?,?)`,
		req.UserID, req.RequesterAuthKeyID, req.Reason, req.ConfirmHashDigest[:], req.RequestedAt, req.ExecuteAt)
	if err != nil {
		return AccountDeletionRequest{}, false, fmt.Errorf("insert account deletion request: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return AccountDeletionRequest{}, false, err
	}
	created, err := scanAccountDeletionRequest(tx.QueryRowContext(ctx,
		`SELECT `+accountDeletionRequestColumns+` FROM account_deletion_requests WHERE id=?`, id))
	if err != nil {
		return AccountDeletionRequest{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return AccountDeletionRequest{}, false, err
	}
	return created, true, nil
}

// PendingAccountDeletionByHash returns the pending deletion request matching the
// confirmphone token digest.
func (s *Store) PendingAccountDeletionByHash(ctx context.Context, userID int64, digest [32]byte) (AccountDeletionRequest, bool, error) {
	return pendingAccountDeletionQuery(ctx, s.DB, userID, digest[:], false)
}

// SetAccountDeletionMessage records the 777000 confirmation message of a
// pending deletion request so it can be edited when the request is cancelled.
func (s *Store) SetAccountDeletionMessage(ctx context.Context, id, messageID int64) error {
	if id <= 0 || messageID <= 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`UPDATE account_deletion_requests SET message_id=? WHERE id=? AND state='pending'`, messageID, id)
	return err
}

// CancelAccountDeletion cancels the pending request for digest, returns it and
// revokes the auth key that requested the deletion.
func (s *Store) CancelAccountDeletion(ctx context.Context, userID int64, digest [32]byte, now int64) (AccountDeletionRequest, []Authorization, error) {
	if userID <= 0 || now == 0 {
		return AccountDeletionRequest{}, nil, ErrAccountDeletionHashInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return AccountDeletionRequest{}, nil, err
	}
	defer tx.Rollback()

	var lockedID int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM users WHERE id=? FOR UPDATE`, userID).Scan(&lockedID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AccountDeletionRequest{}, nil, ErrAccountDeletionHashInvalid
		}
		return AccountDeletionRequest{}, nil, err
	}
	pending, ok, err := pendingAccountDeletionQuery(ctx, tx, userID, digest[:], true)
	if err != nil {
		return AccountDeletionRequest{}, nil, err
	}
	if !ok {
		return AccountDeletionRequest{}, nil, ErrAccountDeletionHashInvalid
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE account_deletion_requests SET state='cancelled', completed_at=? WHERE id=? AND state='pending'`,
		now, pending.ID); err != nil {
		return AccountDeletionRequest{}, nil, fmt.Errorf("cancel account deletion request: %w", err)
	}
	var revoked []Authorization
	if keyHex := strings.TrimSpace(pending.RequesterAuthKeyID); keyHex != "" {
		a, err := scanAuthorization(tx.QueryRowContext(ctx,
			`SELECT `+authorizationColumns+` FROM authorizations WHERE user_id=? AND auth_key_id=? FOR UPDATE`,
			userID, keyHex))
		switch {
		case err == nil:
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM authorizations WHERE user_id=? AND auth_key_id=?`, userID, keyHex); err != nil {
				return AccountDeletionRequest{}, nil, err
			}
			if _, err := deleteAuthKeyTreeTx(ctx, tx, keyHex, userID); err != nil {
				return AccountDeletionRequest{}, nil, err
			}
			revoked = append(revoked, a)
		case errors.Is(err, sql.ErrNoRows):
		default:
			return AccountDeletionRequest{}, nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return AccountDeletionRequest{}, nil, err
	}
	return pending, revoked, nil
}

// AbandonAccountDeletion marks a pending request cancelled without revoking any
// auth key (used when the confirmation message could not be delivered).
func (s *Store) AbandonAccountDeletion(ctx context.Context, id int64) error {
	if id <= 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx,
		`UPDATE account_deletion_requests SET state='cancelled', completed_at=? WHERE id=? AND state='pending'`,
		time.Now().Unix(), id)
	return err
}

// DueAccountDeletions lists pending deletion requests whose 7-day window ended.
func (s *Store) DueAccountDeletions(ctx context.Context, now int64, limit int) ([]AccountDeletionCandidate, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.DB.QueryContext(ctx, `
		SELECT id, user_id, execute_at FROM account_deletion_requests
		WHERE state='pending' AND execute_at<=?
		ORDER BY execute_at, id LIMIT ?`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list due account deletions: %w", err)
	}
	defer rows.Close()
	var out []AccountDeletionCandidate
	for rows.Next() {
		c := AccountDeletionCandidate{Source: AccountDeletionPendingRequestExpiry}
		if err := rows.Scan(&c.RequestID, &c.UserID, &c.DueAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ExecuteAccountDeletion applies the tombstone boundary for userID. For
// password_reset_expiry the pending request must still be due; manual sources
// are admission decisions made by the caller.
func (s *Store) ExecuteAccountDeletion(ctx context.Context, userID int64, source AccountDeletionSource, reason string, now int64) (AccountDeletionResult, error) {
	return s.executeAccountDeletion(ctx, userID, source, reason, now, 0)
}

func (s *Store) executeAccountDeletion(ctx context.Context, userID int64, source AccountDeletionSource, reason string, now, requiredRequestID int64) (AccountDeletionResult, error) {
	if userID <= 0 || now == 0 || !validAccountDeletionSource(source) {
		return AccountDeletionResult{}, ErrAccountDeletionForbidden
	}
	if userID == OfficialServiceUserID {
		return AccountDeletionResult{}, ErrAccountDeletionForbidden
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return AccountDeletionResult{}, err
	}
	defer tx.Rollback()

	var deletedAt int64
	if err := tx.QueryRowContext(ctx, `SELECT deleted_at FROM users WHERE id=? FOR UPDATE`, userID).Scan(&deletedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AccountDeletionResult{}, sql.ErrNoRows
		}
		return AccountDeletionResult{}, err
	}
	if deletedAt > 0 {
		u, err := s.GetUserByID(ctx, userID)
		if err != nil {
			return AccountDeletionResult{}, err
		}
		return AccountDeletionResult{User: u, Changed: false}, nil
	}
	if source == AccountDeletionPendingRequestExpiry || requiredRequestID > 0 {
		var requestID int64
		query := `SELECT id FROM account_deletion_requests WHERE user_id=? AND state='pending' AND execute_at<=?`
		args := []any{userID, now}
		if requiredRequestID > 0 {
			query = `SELECT id FROM account_deletion_requests WHERE id=? AND user_id=? AND state='pending' AND execute_at<=?`
			args = []any{requiredRequestID, userID, now}
		} else {
			query += ` ORDER BY execute_at,id LIMIT 1`
		}
		query += ` FOR UPDATE`
		err := tx.QueryRowContext(ctx, query, args...).Scan(&requestID)
		if errors.Is(err, sql.ErrNoRows) {
			u, gerr := s.GetUserByID(ctx, userID)
			if gerr != nil {
				return AccountDeletionResult{}, gerr
			}
			return AccountDeletionResult{User: u, Changed: false}, nil
		}
		if err != nil {
			return AccountDeletionResult{}, err
		}
		requiredRequestID = requestID
	}
	if source == AccountDeletionPasswordResetExpiry {
		// Re-check the pending reset under the same transaction lock: a
		// concurrent decline/cancel that cleared pending_reset_date must win.
		var pendingReset int
		err := tx.QueryRowContext(ctx,
			`SELECT pending_reset_date FROM user_passwords WHERE user_id=? FOR UPDATE`, userID).Scan(&pendingReset)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (pendingReset == 0 || int64(pendingReset) > now)) {
			u, gerr := s.GetUserByID(ctx, userID)
			if gerr != nil {
				return AccountDeletionResult{}, gerr
			}
			return AccountDeletionResult{User: u, Changed: false}, nil
		}
		if err != nil {
			return AccountDeletionResult{}, err
		}
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE user_id=? FOR UPDATE`, userID)
	if err != nil {
		return AccountDeletionResult{}, err
	}
	var revoked []Authorization
	for rows.Next() {
		a, err := scanAuthorization(rows)
		if err != nil {
			rows.Close()
			return AccountDeletionResult{}, err
		}
		revoked = append(revoked, a)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return AccountDeletionResult{}, err
	}
	rows.Close()

	if _, err := tx.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, userID); err != nil {
		return AccountDeletionResult{}, err
	}
	for _, a := range revoked {
		if _, err := deleteAuthKeyTreeTx(ctx, tx, a.AuthKeyID, userID); err != nil {
			return AccountDeletionResult{}, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, userID); err != nil {
		return AccountDeletionResult{}, err
	}
	// Basic groups owned by the deleted user: transfer ownership to the oldest
	// remaining member, or delete the group when nobody else is left.
	groupRows, err := tx.QueryContext(ctx,
		`SELECT id, photo_id FROM basic_groups WHERE creator_id=? FOR UPDATE`, userID)
	if err != nil {
		return AccountDeletionResult{}, err
	}
	type ownedGroup struct{ id, photoID int64 }
	var ownedGroups []ownedGroup
	for groupRows.Next() {
		var g ownedGroup
		if err := groupRows.Scan(&g.id, &g.photoID); err != nil {
			groupRows.Close()
			return AccountDeletionResult{}, err
		}
		ownedGroups = append(ownedGroups, g)
	}
	if err := groupRows.Err(); err != nil {
		groupRows.Close()
		return AccountDeletionResult{}, err
	}
	groupRows.Close()
	for _, g := range ownedGroups {
		var successor int64
		serr := tx.QueryRowContext(ctx,
			`SELECT user_id FROM basic_group_members WHERE chat_id=? AND user_id<>? ORDER BY joined_at,user_id LIMIT 1`,
			g.id, userID).Scan(&successor)
		switch {
		case errors.Is(serr, sql.ErrNoRows):
			if err := deleteBasicGroupDataTx(ctx, tx, g.id, g.photoID); err != nil {
				return AccountDeletionResult{}, err
			}
		case serr != nil:
			return AccountDeletionResult{}, serr
		default:
			if _, err := tx.ExecContext(ctx,
				`UPDATE basic_group_members SET role='owner' WHERE chat_id=? AND user_id=?`, g.id, successor); err != nil {
				return AccountDeletionResult{}, err
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE basic_groups SET creator_id=?, version=version+1 WHERE id=?`, successor, g.id); err != nil {
				return AccountDeletionResult{}, err
			}
		}
	}
	for _, q := range []string{
		`DELETE FROM user_passwords WHERE user_id=?`,
		`DELETE FROM user_contacts WHERE owner_id=? OR contact_id=?`,
		`DELETE FROM contact_avatars WHERE owner_id=? OR target_id=?`,
		`DELETE FROM birthday_suggestions WHERE owner_id=? OR target_id=?`,
		`DELETE FROM saved_music WHERE user_id=?`,
		`DELETE FROM user_state WHERE user_id=?`,
		`DELETE FROM user_privacy WHERE user_id=?`,
		`DELETE FROM scheduled_messages WHERE owner_id=?`,
		`DELETE FROM dialog_meta WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM dialog_read WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM message_hidden WHERE user_id=?`,
		`DELETE FROM user_updates WHERE user_id=?`,
		`DELETE FROM message_pins WHERE owner_id=?`,
		`DELETE FROM basic_group_members WHERE user_id=?`,
		`DELETE FROM basic_group_join_requests WHERE user_id=?`,
		`DELETE FROM basic_group_photo_previews WHERE user_id=?`,
		`DELETE FROM basic_group_read_events WHERE user_id=?`,
		`DELETE FROM chat_history_ttl WHERE user_a=? OR user_b=?`,
		`DELETE FROM user_dialog_filters WHERE owner_id=?`,
		`DELETE FROM user_dialog_settings WHERE user_id=?`,
		`DELETE FROM user_global_privacy WHERE user_id=?`,
		`DELETE FROM message_pins WHERE peer_id=?`,
		`DELETE FROM scheduled_messages WHERE peer_id=?`,
		`DELETE FROM files WHERE owner_id=?`,
		`DELETE FROM photos WHERE owner_id=?`,
		`DELETE FROM documents WHERE owner_id=?`,
		`DELETE FROM contact_cards WHERE owner_id=? OR user_id=?`,
		`DELETE FROM geo_points WHERE owner_id=?`,
		`DELETE FROM venues WHERE owner_id=?`,
		`DELETE FROM user_themes WHERE owner_id=?`,
		`DELETE FROM user_saved_themes WHERE owner_id=?`,
		`DELETE FROM chat_themes WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM cloud_themes WHERE creator_user_id=?`,
		`DELETE FROM user_saved_wallpapers WHERE owner_id=?`,
		`DELETE FROM chat_wallpapers WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM wallpaper_locks WHERE owner_id=?`,
		`DELETE FROM custom_wallpapers WHERE creator_user_id=?`,
		`DELETE FROM call_ratings WHERE user_id=? OR peer_id=?`,
		`DELETE FROM call_records WHERE caller_id=? OR callee_id=?`,
		`DELETE FROM group_call_participants WHERE user_id=?`,
		`DELETE FROM group_call_messages WHERE sender_user_id=?`,
		`DELETE FROM group_call_default_join_as WHERE user_id=?`,
		`DELETE FROM group_call_invites WHERE inviter_user_id=? OR invitee_user_id=?`,
		`DELETE FROM group_call_schedule_subscribers WHERE user_id=?`,
		`DELETE FROM group_call_chain_blocks WHERE author_user_id=?`,
		`DELETE FROM message_auth_key_hidden WHERE message_id IN (SELECT id FROM messages WHERE from_id=? OR to_id=?)`,
		`DELETE FROM message_auth_key_visible WHERE message_id IN (SELECT id FROM messages WHERE from_id=? OR to_id=?)`,
		`DELETE FROM auth_delivery_reports WHERE issued_user_id=?`,
		`DELETE FROM peer_translations WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM upload_parts WHERE owner_id=?`,
		`DELETE FROM upload_receipts WHERE owner_id=?`,
		`DELETE FROM album_group_reservations WHERE owner_id=? OR peer_id=?`,
		`DELETE FROM basic_group_invites WHERE creator_id=?`,
	} {
		args := []any{userID}
		if strings.Count(q, "?") == 2 {
			args = append(args, userID)
		}
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return AccountDeletionResult{}, fmt.Errorf("delete account: %w", err)
		}
	}
	if r := []rune(reason); len(r) > 1024 {
		reason = string(r[:1024])
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE users SET phone=?, first_name='Deleted Account', last_name='', username=NULL, login_email=NULL, bio='',
			birthday_day=0, birthday_month=0, birthday_year=0,
			profile_photo_id=0, profile_photo_dc=0, profile_photo_thumb=NULL, premium=0,
			last_seen_at=0, deleted_at=?, deletion_source=?, deletion_reason=?
		WHERE id=?`, deletedAccountPhone(userID), now, string(source), reason, userID); err != nil {
		return AccountDeletionResult{}, fmt.Errorf("mark deleted account: %w", err)
	}
	var requestUpdate string
	var requestArgs []any
	if requiredRequestID > 0 {
		requestUpdate = `UPDATE account_deletion_requests SET state='executed', completed_at=? WHERE id=? AND user_id=? AND state='pending'`
		requestArgs = []any{now, requiredRequestID, userID}
		if _, err := tx.ExecContext(ctx, `UPDATE account_deletion_requests SET state='cancelled', completed_at=? WHERE user_id=? AND id<>? AND state='pending'`, now, userID, requiredRequestID); err != nil {
			return AccountDeletionResult{}, err
		}
	} else {
		requestUpdate = `UPDATE account_deletion_requests SET state='executed', completed_at=? WHERE user_id=? AND state='pending'`
		requestArgs = []any{now, userID}
	}
	if _, err := tx.ExecContext(ctx, requestUpdate, requestArgs...); err != nil {
		return AccountDeletionResult{}, err
	}
	u, err := scanDeletedUserRow(tx.QueryRowContext(ctx,
		`SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio, birthday_day,
			birthday_month, birthday_year, profile_photo_id, profile_photo_dc, profile_photo_thumb,
			last_seen_at, created_at, premium, deleted_at FROM users WHERE id=?`, userID))
	if err != nil {
		return AccountDeletionResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return AccountDeletionResult{}, err
	}
	return AccountDeletionResult{User: u, Changed: true, RevokedAuthorizations: revoked}, nil
}

// ExecutePendingAccountDeletion binds execution to the exact request observed
// by the caller and revalidates its pending/due state under the user lock.
func (s *Store) ExecutePendingAccountDeletion(ctx context.Context, userID, requestID int64, source AccountDeletionSource, reason string, now int64) (AccountDeletionResult, error) {
	if source != AccountDeletionManual && source != AccountDeletionForgotPassword && source != AccountDeletionTOSDecline {
		return AccountDeletionResult{}, ErrAccountDeletionForbidden
	}
	return s.executeAccountDeletion(ctx, userID, source, reason, now, requestID)
}

// DeleteAccount deletes userID immediately (manual source) and returns any
// error from the tombstone boundary.
func (s *Store) DeleteAccount(ctx context.Context, userID int64) error {
	_, err := s.ExecuteAccountDeletion(ctx, userID, AccountDeletionManual, "", time.Now().Unix())
	return err
}

func validAccountDeletionSource(source AccountDeletionSource) bool {
	switch source {
	case AccountDeletionManual, AccountDeletionForgotPassword, AccountDeletionTOSDecline, AccountDeletionPasswordResetExpiry, AccountDeletionPendingRequestExpiry:
		return true
	default:
		return false
	}
}

func scanDeletedUserRow(row interface{ Scan(...any) error }) (*User, error) {
	var u User
	var deletedAt int64
	err := row.Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName, &u.LastName, &u.Bio,
		&u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear, &u.ProfilePhotoID, &u.ProfilePhotoDC,
		&u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt)
	if err != nil {
		return nil, err
	}
	u.Deleted = deletedAt != 0
	return &u, nil
}

// ConfirmPhoneDigest computes the stored digest of a confirmphone token: the
// SHA-256 of the raw hex token string.
func ConfirmPhoneDigest(token string) [32]byte {
	return sha256.Sum256([]byte(token))
}
