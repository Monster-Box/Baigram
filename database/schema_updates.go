package database

import "context"

func (s *Store) ensureUpdatesSchema(ctx context.Context) error {
	tables := []string{
		`CREATE TABLE IF NOT EXISTS user_updates (
			user_id BIGINT NOT NULL,
			pts BIGINT NOT NULL,
			date INT NOT NULL,
			kind TINYINT NOT NULL,
			message_id BIGINT NOT NULL DEFAULT 0,
			peer_id BIGINT NOT NULL DEFAULT 0,
			payload MEDIUMBLOB NULL,
			PRIMARY KEY (user_id, pts),
			KEY idx_updates_date (user_id, date)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS dialog_read (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			read_inbox_max_id BIGINT NOT NULL DEFAULT 0,
			read_outbox_max_id BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, peer_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS message_hidden (
			user_id BIGINT NOT NULL,
			message_id BIGINT NOT NULL,
			hidden_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (user_id, message_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS message_auth_key_hidden (
			message_id BIGINT NOT NULL,
			auth_key_id VARCHAR(32) NOT NULL,
			PRIMARY KEY (message_id, auth_key_id),
			KEY idx_auth_key (auth_key_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS message_auth_key_visible (
			message_id BIGINT NOT NULL,
			auth_key_id VARCHAR(32) NOT NULL,
			PRIMARY KEY (message_id, auth_key_id),
			KEY idx_auth_key (auth_key_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range tables {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if err := s.addColumn(ctx, `ALTER TABLE user_updates ADD COLUMN payload MEDIUMBLOB NULL`); err != nil {
		return err
	}
	if err := s.addColumn(ctx, `ALTER TABLE user_updates ADD KEY idx_updates_message (message_id)`); err != nil {
		return err
	}
	//seq must be0
	//这里将整个表的seq改为0
	if _, err := s.DB.ExecContext(ctx, `UPDATE user_state SET seq=0 WHERE seq<>0`); err != nil {
		return err
	}
	return s.backfillUpdates(ctx)
}
//backfill updates
func (s *Store) backfillUpdates(ctx context.Context) error {
	var count int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_updates`).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return nil
	}
	if _, err := s.DB.ExecContext(ctx, `INSERT IGNORE INTO user_updates (user_id, pts, date, kind, message_id, peer_id)
		SELECT from_id, id, date, 1, id, to_id FROM messages`); err != nil {
		return err
	}
	_, err := s.DB.ExecContext(ctx, `INSERT IGNORE INTO user_updates (user_id, pts, date, kind, message_id, peer_id)
		SELECT to_id, id, date, 1, id, from_id FROM messages WHERE from_id <> to_id`)
	return err
}
