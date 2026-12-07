package database

import (
	"context"
	"database/sql"
	"fmt"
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
		 ON DUPLICATE KEY UPDATE user_id=VALUES(user_id), server_salt=VALUES(server_salt), expires_at=VALUES(expires_at)`,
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
	rows, err := s.DB.QueryContext(ctx, `
		SELECT k.auth_key_id, k.auth_key, k.user_id, k.key_type, k.server_salt, k.expires_in, k.expires_at, k.created_at
		FROM auth_keys k JOIN users u ON u.id = k.user_id
		WHERE k.key_type = 1`)
	if err != nil {
		return nil, err
	}
	return scanAuthKeyRecords(rows)
}

//加载tempauthkey
func (s *Store) LoadTempAuthKeyRecords(ctx context.Context, now int64) ([]AuthKeyRecord, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT auth_key_id, auth_key, COALESCE(user_id,0), key_type, server_salt, expires_in, expires_at, created_at
		FROM auth_keys
		WHERE key_type <> 1 AND (expires_at = 0 OR expires_at > ?)`, now)
	if err != nil {
		return nil, err
	}
	return scanAuthKeyRecords(rows)
}

//删除过期tmpauthkey
func (s *Store) DeleteExpiredAuthKeys(ctx context.Context, now int64) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM auth_keys WHERE key_type <> 1 AND expires_at > 0 AND expires_at <= ?`, now)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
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
