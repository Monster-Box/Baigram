package database

import "context"

// ensureGeoSchema 建位置消息（geo_points）与场馆消息（venues）表及其索引。
// 失败由调用方降级告警（不阻断启动，也不影响其他消息功能）。
func (s *Store) ensureGeoSchema(ctx context.Context) error {
	tables := []string{
		`CREATE TABLE IF NOT EXISTS geo_points (
			id BIGINT PRIMARY KEY,
			owner_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL,
			lat DOUBLE NOT NULL,
			lng DOUBLE NOT NULL,
			accuracy_radius INT NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_owner (owner_id, id),
			KEY idx_created (created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS venues (
			id BIGINT PRIMARY KEY,
			owner_id BIGINT NOT NULL,
			access_hash BIGINT NOT NULL,
			lat DOUBLE NOT NULL,
			lng DOUBLE NOT NULL,
			title VARCHAR(256) NOT NULL DEFAULT '',
			address VARCHAR(512) NOT NULL DEFAULT '',
			provider VARCHAR(64) NOT NULL DEFAULT '',
			venue_id VARCHAR(256) NOT NULL DEFAULT '',
			venue_type VARCHAR(256) NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			KEY idx_owner (owner_id, id),
			KEY idx_created (created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, stmt := range tables {
		if _, err := s.DB.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// 旧表补 created_at 索引（孤儿清理按 created_at 过滤 + LIMIT；重复键名 1061 会被忽略）。
	indexes := []string{
		`ALTER TABLE geo_points ADD KEY idx_created (created_at)`,
		`ALTER TABLE venues ADD KEY idx_created (created_at)`,
	}
	for _, ddl := range indexes {
		if err := s.addColumn(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}
