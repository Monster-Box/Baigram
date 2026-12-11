package database

import "context"

func (s *Store) ensureDeveloperAppsSchema(ctx context.Context) error {
	tables := []string{
		`CREATE TABLE IF NOT EXISTS store_meta (
			k VARCHAR(64) PRIMARY KEY,
			v TEXT NOT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS developer_apps (
			api_id INT NOT NULL,
			api_hash VARCHAR(64) NOT NULL DEFAULT '',
			user_id BIGINT NOT NULL DEFAULT 0,
			title VARCHAR(128) NOT NULL DEFAULT '',
			short_name VARCHAR(64) NOT NULL DEFAULT '',
			url VARCHAR(255) NOT NULL DEFAULT '',
			platform VARCHAR(32) NOT NULL DEFAULT '',
			description VARCHAR(512) NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (api_id),
			KEY idx_user (user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range tables {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
