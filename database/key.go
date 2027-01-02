package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SaveAuthKey persists an auth_key for reconnect after restart.
func (s *Store) SaveAuthKey(ctx context.Context, authKeyIDHex string, key []byte, userID int64, keyType int, salt int64, expiresIn int, expiresAt int64) error {
	if keyType < 1 || keyType > 3 {
		return fmt.Errorf("refuse to persist auth key type=%d", keyType)
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO auth_keys (auth_key_id, auth_key, user_id, key_type, server_salt, expires_in, expires_at)
		 VALUES (?,?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE
			user_id = IF(VALUES(user_id)=0, user_id, VALUES(user_id)),
			server_salt = VALUES(server_salt),
			expires_at = VALUES(expires_at)`,
		authKeyIDHex, key, userID, keyType, salt, expiresIn, expiresAt)
	return err
}

// AuthKeyRecord is a persisted permanent key with its login binding.
type AuthKeyRecord struct {
	AuthKeyIDHex string
	AuthKey      []byte
	UserID       int64
	KeyType      int
	ServerSalt   int64
	ExpiresIn    int
	ExpiresAt    int64 //i64
	CreatedAt    time.Time
}

// LoadAuthKeyRecords loads only keys bound to a real user, never temp keys or orphans.
func (s *Store) LoadAuthKeyRecords(ctx context.Context) ([]AuthKeyRecord, error) {
	// A password_pending (unfinished 2FA) login must restore with userID 0 so
	// the unauthenticated session is never indexed under the account or sent
	// its pushes before the password is verified.
	rows, err := s.DB.QueryContext(ctx, `
		SELECT k.auth_key_id, k.auth_key,
			CASE WHEN a.password_pending = 1 THEN 0 ELSE k.user_id END,
			k.key_type, k.server_salt, k.expires_in, k.expires_at, k.created_at
		FROM auth_keys k
		JOIN authorizations a ON a.auth_key_id = k.auth_key_id AND a.user_id = k.user_id
		JOIN users u ON u.id = k.user_id
		WHERE k.key_type = 1
		  AND NOT EXISTS (
			SELECT 1 FROM revoked_auth_keys r WHERE r.auth_key_id = k.auth_key_id
		  )`)
	if err != nil {
		return nil, err
	}
	return scanAuthKeyRecords(rows)
}

// AuthKeyByIDActive 查未被撤销的 key, bindTempAuthKey 用
func (s *Store) AuthKeyByIDActive(ctx context.Context, authKeyIDHex string) (AuthKeyRecord, bool, error) {
	// password_pending keys report userID 0: callers resolving the permanent
	// session of an unfinished 2FA login must not treat it as authenticated.
	rows, err := s.DB.QueryContext(ctx, `
		SELECT k.auth_key_id, k.auth_key,
			CASE WHEN EXISTS (
				SELECT 1 FROM authorizations a
				WHERE a.auth_key_id = k.auth_key_id AND a.password_pending = 1
			) THEN 0 ELSE COALESCE(k.user_id,0) END,
			k.key_type, k.server_salt, k.expires_in, k.expires_at, k.created_at
		FROM auth_keys k
		WHERE k.auth_key_id = ?
		  AND NOT EXISTS (SELECT 1 FROM revoked_auth_keys r WHERE r.auth_key_id = k.auth_key_id)`, authKeyIDHex)
	if err != nil {
		return AuthKeyRecord{}, false, err
	}
	recs, err := scanAuthKeyRecords(rows)
	if err != nil {
		return AuthKeyRecord{}, false, err
	}
	if len(recs) == 0 {
		return AuthKeyRecord{}, false, nil
	}
	return recs[0], true, nil
}

// AuthKeyByID loads one key row regardless of login or revocation state.
func (s *Store) AuthKeyByID(ctx context.Context, authKeyIDHex string) (AuthKeyRecord, bool, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT auth_key_id, auth_key, COALESCE(user_id,0), key_type, server_salt, expires_in, expires_at, created_at
		FROM auth_keys WHERE auth_key_id = ?`, authKeyIDHex)
	if err != nil {
		return AuthKeyRecord{}, false, err
	}
	recs, err := scanAuthKeyRecords(rows)
	if err != nil {
		return AuthKeyRecord{}, false, err
	}
	if len(recs) == 0 {
		return AuthKeyRecord{}, false, nil
	}
	return recs[0], true, nil
}

// 加载tempauthkey
func (s *Store) LoadTempAuthKeyRecords(ctx context.Context, now int64) ([]AuthKeyRecord, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT auth_key_id, auth_key, COALESCE(user_id,0), key_type, server_salt, expires_in, expires_at, created_at
		FROM auth_keys
		WHERE key_type IN (2,3) AND (expires_at = 0 OR expires_at > ?)
		  AND NOT EXISTS (SELECT 1 FROM revoked_auth_keys r WHERE r.auth_key_id = auth_keys.auth_key_id)`, now)
	if err != nil {
		return nil, err
	}
	return scanAuthKeyRecords(rows)
}

// 删除过期tmpauthkey
func (s *Store) DeleteExpiredAuthKeys(ctx context.Context, now int64) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE key_type IN (1,2,3) AND expires_at > 0 AND expires_at <= ?`, now)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// PruneStaleAuthArtifacts 启动时清垃圾: 永久化的temp key + 指向不存在perm的绑定
func (s *Store) PruneStaleAuthArtifacts(ctx context.Context) (int64, error) {
	var total int64
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE key_type IN (2,3) AND expires_at = 0`)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	total += n
	//清理绑定到已撤销和不存在的perm key的临时key与绑定
	res, err = s.DB.ExecContext(ctx, `
		DELETE k FROM auth_keys k
		JOIN temp_key_bindings b ON b.temp_auth_key_id = k.auth_key_id
		LEFT JOIN auth_keys p ON p.auth_key_id = b.perm_auth_key_id
		LEFT JOIN revoked_auth_keys r ON r.auth_key_id = b.perm_auth_key_id
		WHERE k.key_type IN (2,3) AND (p.auth_key_id IS NULL OR r.auth_key_id IS NOT NULL)`)
	if err != nil {
		return total, err
	}
	n, _ = res.RowsAffected()
	total += n
	res, err = s.DB.ExecContext(ctx, `
		DELETE k FROM auth_keys k
		JOIN revoked_auth_keys r ON r.auth_key_id = k.auth_key_id
		WHERE k.key_type IN (2,3)`)
	if err != nil {
		return total, err
	}
	n, _ = res.RowsAffected()
	total += n
	res, err = s.DB.ExecContext(ctx, `
		DELETE k FROM auth_keys k
		JOIN revoked_auth_keys r ON r.auth_key_id = k.auth_key_id
		WHERE k.key_type = 1
		  AND NOT EXISTS (SELECT 1 FROM authorizations a WHERE a.auth_key_id = k.auth_key_id)`)
	if err != nil {
		return total, err
	}
	n, _ = res.RowsAffected()
	total += n
	res, err = s.DB.ExecContext(ctx,
		`DELETE b FROM temp_key_bindings b
		 LEFT JOIN auth_keys k ON k.auth_key_id = b.perm_auth_key_id
		 LEFT JOIN revoked_auth_keys r ON r.auth_key_id = b.perm_auth_key_id
		 WHERE k.auth_key_id IS NULL OR r.auth_key_id IS NOT NULL`)
	if err != nil {
		return total, err
	}
	n, _ = res.RowsAffected()
	total += n
	//未绑定perm的临时key 无法用于登录，启动时一并清理
	res, err = s.DB.ExecContext(ctx, `
		DELETE k FROM auth_keys k
		LEFT JOIN temp_key_bindings b ON b.temp_auth_key_id = k.auth_key_id
		WHERE k.key_type IN (2,3) AND b.temp_auth_key_id IS NULL`)
	if err != nil {
		return total, err
	}
	n, _ = res.RowsAffected()
	total += n
	return total, nil
}

// LoadAuthKeys returns all persisted auth keys as hex-id -> key bytes.
func scanAuthKeyRecords(rows *sql.Rows) ([]AuthKeyRecord, error) {
	defer rows.Close()
	var out []AuthKeyRecord
	for rows.Next() {
		var r AuthKeyRecord
		if err := rows.Scan(&r.AuthKeyIDHex, &r.AuthKey, &r.UserID, &r.KeyType,
			&r.ServerSalt, &r.ExpiresIn, &r.ExpiresAt, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) LoadAuthKeys(ctx context.Context) (map[string][]byte, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT auth_key_id, auth_key FROM auth_keys`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]byte)
	for rows.Next() {
		var id string
		var key []byte
		if err := rows.Scan(&id, &key); err != nil {
			return nil, err
		}
		out[id] = key
	}
	return out, rows.Err()
}

func (s *Store) DeleteAuthKey(ctx context.Context, authKeyIDHex string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM temp_key_bindings WHERE temp_auth_key_id=? OR perm_auth_key_id=?`,
		authKeyIDHex, authKeyIDHex); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM auth_keys WHERE auth_key_id=?`, authKeyIDHex); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) DeleteUserAuthKeys(ctx context.Context, userID int64) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM temp_key_bindings WHERE perm_auth_key_id IN (SELECT auth_key_id FROM auth_keys WHERE user_id=?)`,
		userID); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, userID)
	if err != nil {
		return 0, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return affected, nil
}

// TempKeysForPerm lists temp keys still bound to a perm key.
func (s *Store) TempKeysForPerm(ctx context.Context, permHex string) ([]string, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT temp_auth_key_id FROM temp_key_bindings WHERE perm_auth_key_id=?`, permHex)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0, 4)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// LookupTempBinding resolves a temp key to its perm key from the durable table.
func (s *Store) LookupTempBinding(ctx context.Context, tempHex string) (string, bool, error) {
	var perm string
	err := s.DB.QueryRowContext(ctx,
		`SELECT perm_auth_key_id FROM temp_key_bindings WHERE temp_auth_key_id=?`, tempHex).Scan(&perm)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return perm, true, nil
}

// deleteAuthKeyTreeTx removes the permanent key, its bound temp keys and all
// bindings, then tombstones every removed key so stale writes cannot resurrect them.
func deleteAuthKeyTreeTx(ctx context.Context, tx *sql.Tx, permHex string, userID int64) ([]string, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT temp_auth_key_id FROM temp_key_bindings WHERE perm_auth_key_id=?`, permHex)
	if err != nil {
		return nil, err
	}
	var temps []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			rows.Close()
			return nil, err
		}
		temps = append(temps, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	ids := append([]string{permHex}, temps...)
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM temp_key_bindings WHERE perm_auth_key_id IN (`+placeholders(len(ids))+`)`, args...); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE auth_key_id IN (`+placeholders(len(ids))+`)`, args...); err != nil {
		return nil, err
	}
	for _, id := range ids {
		if err := putAuthKeyTombstone(ctx, tx, id, userID); err != nil {
			return nil, err
		}
	}
	return temps, nil
}

// DeleteAuthKeyTree removes the perm key tree and tombstones every key.
func (s *Store) DeleteAuthKeyTree(ctx context.Context, permHex string) ([]string, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var userID int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(user_id,0) FROM auth_keys WHERE auth_key_id=?`, permHex).Scan(&userID); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	temps, err := deleteAuthKeyTreeTx(ctx, tx, permHex, userID)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return temps, nil
}

// terminates every key of a user except the ones to keep
func (s *Store) DeleteUserAuthKeysExcept(ctx context.Context, userID int64, keep []string) ([]string, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT auth_key_id FROM auth_keys WHERE user_id=?`, userID)
	if err != nil {
		return nil, err
	}
	keepSet := make(map[string]struct{}, len(keep))
	for _, k := range keep {
		keepSet[strings.ToLower(k)] = struct{}{}
	}
	var del []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		if _, ok := keepSet[strings.ToLower(id)]; !ok {
			del = append(del, id)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(del) == 0 {
		return nil, tx.Commit()
	}
	args := make([]any, len(del))
	for i, id := range del {
		args[i] = id
	}
	ph := placeholders(len(del))
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM temp_key_bindings WHERE perm_auth_key_id IN (`+ph+`) OR temp_auth_key_id IN (`+ph+`)`,
		append(append([]any{}, args...), args...)...); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE auth_key_id IN (`+ph+`)`, args...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return del, nil
}
