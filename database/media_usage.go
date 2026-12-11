package database

import "context"

func (s *Store) MediaUsageBytes(ctx context.Context) (int64, error) {
	var total int64
	err := s.DB.QueryRowContext(ctx, `
		SELECT
		  COALESCE((SELECT SUM(sz) FROM (
		      SELECT object_key, MAX(size) AS sz FROM file_blobs GROUP BY object_key
		  ) b), 0)
		+ COALESCE((SELECT SUM(j.sz) FROM photos p, JSON_TABLE(
		      COALESCE(p.sizes, '[]'), '$[*]' COLUMNS(sz BIGINT PATH '$.s')
		  ) j WHERE p.deleted_at IS NULL), 0)`).Scan(&total)
	return total, err
}
