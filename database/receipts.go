package database

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type UploadReceipt struct {
	OwnerID    int64
	FileID     int64
	Kind       string
	IntentHash []byte
	MediaID    int64
}

func (s *Store) GetUploadReceipt(ctx context.Context, ownerID, fileID int64, kind string) (*UploadReceipt, bool, error) {
	var r UploadReceipt
	err := s.DB.QueryRowContext(ctx,
		`SELECT owner_id, file_id, kind, intent_hash, media_id
		 FROM upload_receipts WHERE owner_id=? AND file_id=? AND kind=?`,
		ownerID, fileID, kind,
	).Scan(&r.OwnerID, &r.FileID, &r.Kind, &r.IntentHash, &r.MediaID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return &r, true, nil
}

func (s *Store) PutUploadReceipt(ctx context.Context, r UploadReceipt) (*UploadReceipt, bool, error) {
	res, err := s.DB.ExecContext(ctx,
		`INSERT INTO upload_receipts (owner_id, file_id, kind, intent_hash, media_id)
		 VALUES (?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE media_id=media_id`,
		r.OwnerID, r.FileID, r.Kind, r.IntentHash, r.MediaID)
	if err != nil {
		return nil, false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	winner, ok, err := s.GetUploadReceipt(ctx, r.OwnerID, r.FileID, r.Kind)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, sql.ErrNoRows
	}
	return winner, affected == 1, nil
}

func (s *Store) DeleteOldUploadReceipts(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 500
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM upload_receipts WHERE created_at < ? ORDER BY created_at LIMIT ?`,
		before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
