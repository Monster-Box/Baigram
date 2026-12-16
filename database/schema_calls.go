package database

import (
	"context"
	"database/sql"
	"errors"
)

const callStartDateBackfillKey = "call_records_start_date_backfill"

func (s *Store) ensureCallsSchema(ctx context.Context) error {
	schema := []string{
		`CREATE TABLE IF NOT EXISTS call_records (
			call_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL DEFAULT 0,
			caller_id BIGINT NOT NULL,
			callee_id BIGINT NOT NULL,
			video TINYINT NOT NULL DEFAULT 0,
			duration INT NOT NULL DEFAULT 0,
			date INT NOT NULL DEFAULT 0,
			start_date INT NOT NULL DEFAULT 0,
			ended_at BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (call_id),
			KEY idx_caller (caller_id),
			KEY idx_callee (callee_id),
			KEY idx_start_date (start_date)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS call_ratings (
			id BIGINT NOT NULL AUTO_INCREMENT,
			call_id BIGINT NOT NULL,
			user_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL DEFAULT 0,
			rating TINYINT UNSIGNED NOT NULL DEFAULT 0,
			comment VARCHAR(1000) NOT NULL DEFAULT '',
			user_initiative TINYINT NOT NULL DEFAULT 0,
			video TINYINT NOT NULL DEFAULT 0,
			duration INT NOT NULL DEFAULT 0,
			call_date INT NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL DEFAULT 0,
			updated_at BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (id),
			UNIQUE KEY uk_call_user (call_id, user_id),
			KEY idx_created (created_at),
			KEY idx_user (user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range schema {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if err := s.addColumn(ctx, `ALTER TABLE call_records ADD COLUMN start_date INT NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if err := s.addColumn(ctx, `ALTER TABLE call_records ADD KEY idx_start_date (start_date)`); err != nil {
		return err
	}
	var marker string
	err := s.DB.QueryRowContext(ctx, `SELECT v FROM store_meta WHERE k=?`, callStartDateBackfillKey).Scan(&marker)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := s.DB.ExecContext(ctx, `UPDATE call_records SET start_date=date WHERE start_date=0 AND date>0 AND duration>0`); err != nil {
			return err
		}
		if _, err := s.DB.ExecContext(ctx, `INSERT INTO store_meta (k, v) VALUES (?, '1') ON DUPLICATE KEY UPDATE v=VALUES(v)`, callStartDateBackfillKey); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return nil
}
