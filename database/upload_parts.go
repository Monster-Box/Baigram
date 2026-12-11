package database

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type UploadPart struct {
	Part   int
	Size   int
	SHA256 []byte
}

func (s *Store) SaveUploadPartIndex(ctx context.Context, ownerID, fileID int64, part, size int, sha []byte) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO upload_parts (owner_id, file_id, part, size, sha256)
		 VALUES (?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE size=VALUES(size), sha256=VALUES(sha256), created_at=CURRENT_TIMESTAMP`,
		ownerID, fileID, part, size, sha)
	return err
}

func (s *Store) UploadPartSlot(ctx context.Context, ownerID, fileID int64, part int) (int64, bool, int, error) {
	var size int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT size FROM upload_parts WHERE owner_id=? AND file_id=? AND part=?`,
		ownerID, fileID, part).Scan(&size)
	exists := true
	if errors.Is(err, sql.ErrNoRows) {
		exists, err = false, nil
	}
	if err != nil {
		return 0, false, 0, err
	}
	var fileParts int
	if err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM upload_parts WHERE owner_id=? AND file_id=?`,
		ownerID, fileID).Scan(&fileParts); err != nil {
		return 0, false, 0, err
	}
	return size, exists, fileParts, nil
}

func (s *Store) ListUploadParts(ctx context.Context, ownerID, fileID int64) ([]UploadPart, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT part, size, sha256 FROM upload_parts WHERE owner_id=? AND file_id=? ORDER BY part`,
		ownerID, fileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UploadPart
	for rows.Next() {
		var p UploadPart
		if err := rows.Scan(&p.Part, &p.Size, &p.SHA256); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) UploadFileSize(ctx context.Context, ownerID, fileID int64) (int64, error) {
	var size int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(size),0) FROM upload_parts WHERE owner_id=? AND file_id=?`,
		ownerID, fileID).Scan(&size)
	return size, err
}

func (s *Store) UploadUsage(ctx context.Context, ownerID int64) (bytes int64, parts int, files int, err error) {
	err = s.DB.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(size),0), COUNT(*), COUNT(DISTINCT file_id)
		 FROM upload_parts WHERE owner_id=?`, ownerID,
	).Scan(&bytes, &parts, &files)
	return bytes, parts, files, err
}

func (s *Store) DeleteUploadPartIndex(ctx context.Context, ownerID, fileID int64) error {
	_, err := s.DB.ExecContext(ctx, `DELETE FROM upload_parts WHERE owner_id=? AND file_id=?`, ownerID, fileID)
	return err
}

func (s *Store) DeleteExpiredUploadParts(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM upload_parts WHERE created_at < ? ORDER BY created_at LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
