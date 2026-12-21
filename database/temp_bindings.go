package database

import (
	"context"
	"database/sql"
	"errors"
)

type TempBinding struct {
	TempAuthKeyID string
	PermAuthKeyID string
	ExpiresAt     int64
}

func (s *Store) TempBindingFor(ctx context.Context, tempID string, now int64) (TempBinding, bool, error) {
	var b TempBinding
	err := s.DB.QueryRowContext(ctx,
		`SELECT temp_auth_key_id, perm_auth_key_id, expires_at
		 FROM temp_key_bindings
		 WHERE temp_auth_key_id = ? AND (expires_at = 0 OR expires_at > ?)`, tempID, now).
		Scan(&b.TempAuthKeyID, &b.PermAuthKeyID, &b.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return TempBinding{}, false, nil
	}
	if err != nil {
		return TempBinding{}, false, err
	}
	return b, true, nil
}

func (s *Store) SaveTempBinding(ctx context.Context, tempID, permID string, expiresAt int64) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO temp_key_bindings (temp_auth_key_id, perm_auth_key_id, expires_at)
		 VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE perm_auth_key_id=VALUES(perm_auth_key_id), expires_at=VALUES(expires_at)`,
		tempID, permID, expiresAt)
	return err
}

func (s *Store) LoadTempBindings(ctx context.Context, now int64) ([]TempBinding, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT temp_auth_key_id, perm_auth_key_id, expires_at
		 FROM temp_key_bindings
		 WHERE expires_at = 0 OR expires_at > ?`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TempBinding
	for rows.Next() {
		var b TempBinding
		if err := rows.Scan(&b.TempAuthKeyID, &b.PermAuthKeyID, &b.ExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) DeleteExpiredTempBindings(ctx context.Context, now int64) (int64, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM temp_key_bindings WHERE expires_at > 0 AND expires_at <= ?`, now)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
