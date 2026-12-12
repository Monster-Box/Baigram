package database

import "context"

func (s *Store) ensureLangSchema(ctx context.Context) error {
	columns := []string{
		`ALTER TABLE users ADD COLUMN lang_pack VARCHAR(32) NOT NULL DEFAULT ''`,
		`ALTER TABLE users ADD COLUMN lang_code VARCHAR(16) NOT NULL DEFAULT ''`,
		`CREATE TABLE IF NOT EXISTS peer_translations (
			owner_id BIGINT NOT NULL,
			peer_id BIGINT NOT NULL,
			disabled TINYINT NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (owner_id, peer_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, ddl := range columns {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}
