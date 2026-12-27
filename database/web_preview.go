package database

import (
	"context"
	"database/sql"
	"time"
)

// 缓存save time
//but if reboot will be clean
const WebPreviewCacheRetention = 30 * 24 * time.Hour


type WebPreview struct {
	URL         string
	Title       string
	Description string
	SiteName    string
	DisplayURL  string
	Type        string
	Author      string
	ContentHash int
	Image       []byte
	ImageWidth  int
	ImageHeight int
	PhotoID     int64
	State       string
	RefreshedAt int64
	ExpiresAt   int64
}

func (s *Store) GetWebPreview(ctx context.Context, hash string) (*WebPreview, error) {
	var p WebPreview
	err := s.DB.QueryRowContext(ctx, `SELECT url,title,description,site_name,display_url,page_type,author,content_hash,image,image_width,image_height,photo_id,state,refreshed_at,expires_at FROM web_preview_cache WHERE url_hash=?`, hash).
		Scan(&p.URL, &p.Title, &p.Description, &p.SiteName, &p.DisplayURL, &p.Type, &p.Author, &p.ContentHash, &p.Image, &p.ImageWidth, &p.ImageHeight, &p.PhotoID, &p.State, &p.RefreshedAt, &p.ExpiresAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func (s *Store) PutWebPreview(ctx context.Context, hash string, p WebPreview) error {
	_, err := s.DB.ExecContext(ctx, `INSERT INTO web_preview_cache(url_hash,url,title,description,site_name,display_url,page_type,author,content_hash,image,image_width,image_height,photo_id,state,refreshed_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE url=VALUES(url),title=VALUES(title),description=VALUES(description),site_name=VALUES(site_name),display_url=VALUES(display_url),page_type=VALUES(page_type),author=VALUES(author),content_hash=VALUES(content_hash),image=VALUES(image),image_width=VALUES(image_width),image_height=VALUES(image_height),photo_id=VALUES(photo_id),state=VALUES(state),refreshed_at=VALUES(refreshed_at),expires_at=VALUES(expires_at)`,
		hash, p.URL, p.Title, p.Description, p.SiteName, p.DisplayURL, p.Type, p.Author, p.ContentHash, p.Image, p.ImageWidth, p.ImageHeight, p.PhotoID, p.State, p.RefreshedAt, p.ExpiresAt)
	return err
}

func (s *Store) CreateWebPreviewPhoto(ctx context.Context, p *Photo) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO files(owner_id,client_id,parts,size,md5,status) VALUES(?,?,?,?,?,1)`, p.OwnerID, p.ID, 1, p.Size, ""); err != nil {
		return err
	}
	var fileID int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM files WHERE owner_id=? AND client_id=?`, p.OwnerID, p.ID).Scan(&fileID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO photos(id,owner_id,file_id,access_hash,file_reference,date,dc_id,width,height,size,sizes,thumb) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, p.ID, p.OwnerID, fileID, p.AccessHash, p.FileReference, p.Date, p.DCID, p.Width, p.Height, p.Size, p.Sizes, p.Thumb); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO web_preview_photos(photo_id) VALUES(?)`, p.ID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) IsWebPreviewPhoto(ctx context.Context, photoID int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM web_preview_photos WHERE photo_id=?`, photoID).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// CleanupOldWebPreviews removes rows that have remained past their refresh
// deadline for the retention period, then soft-deletes preview photos that no
// longer belong to any cached card. The caller removes the returned blobs.
func (s *Store) CleanupOldWebPreviews(ctx context.Context, now time.Time, limit int) ([]ExpiredPhoto, int64, error) {
	if limit <= 0 {
		limit = 100
	}
	cacheCutoff := now.Add(-WebPreviewCacheRetention).Unix()
	photoCutoff := now.Add(-WebPreviewCacheRetention)
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT url_hash FROM web_preview_cache WHERE expires_at<=? ORDER BY expires_at LIMIT ? FOR UPDATE`,
		cacheCutoff, limit)
	if err != nil {
		return nil, 0, err
	}
	var hashes []any
	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			rows.Close()
			return nil, 0, err
		}
		hashes = append(hashes, hash)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	var cacheDeleted int64
	if len(hashes) > 0 {
		res, err := tx.ExecContext(ctx,
			`DELETE FROM web_preview_cache WHERE url_hash IN (`+placeholders(len(hashes))+`)`, hashes...)
		if err != nil {
			return nil, 0, err
		}
		cacheDeleted, err = res.RowsAffected()
		if err != nil {
			return nil, 0, err
		}
	}

	rows, err = tx.QueryContext(ctx,
		`SELECT p.id, p.sizes FROM photos p
		 JOIN web_preview_photos w ON w.photo_id=p.id
		 WHERE p.deleted_at IS NULL AND p.created_at<?
		   AND NOT EXISTS (SELECT 1 FROM web_preview_cache c WHERE c.photo_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='photo' AND m.media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='photo' AND m.reply_media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages sm WHERE sm.media_kind='photo' AND sm.media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages sm WHERE sm.reply_media_kind='photo' AND sm.reply_media_id=p.id)
		 ORDER BY p.created_at LIMIT ? FOR UPDATE`, photoCutoff, limit)
	if err != nil {
		return nil, 0, err
	}
	var photos []ExpiredPhoto
	var ids []any
	for rows.Next() {
		var p ExpiredPhoto
		if err := rows.Scan(&p.ID, &p.Sizes); err != nil {
			rows.Close()
			return nil, 0, err
		}
		photos = append(photos, p)
		ids = append(ids, p.ID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	if len(ids) > 0 {
		if _, err := tx.ExecContext(ctx,
			`UPDATE photos SET deleted_at=NOW() WHERE id IN (`+placeholders(len(ids))+`) AND deleted_at IS NULL`, ids...); err != nil {
			return nil, 0, err
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM web_preview_photos WHERE photo_id IN (`+placeholders(len(ids))+`)`, ids...); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return photos, cacheDeleted, nil
}
