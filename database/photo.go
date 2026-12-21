package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrPhotoNotFound   = errors.New("database: photo not found")
	ErrUploadNotFound  = errors.New("database: upload not found")
	ErrUploadDone      = errors.New("database: upload already committed")
	ErrPhotoIDConflict = errors.New("database: photo id conflict")
)

type UploadKey struct {
	OwnerID  int64
	ClientID int64
}

type Upload struct {
	ID        int64
	OwnerID   int64
	ClientID  int64
	Parts     int
	Size      int64
	MD5       string
	Path      string
	Status    int
	CreatedAt time.Time
}

type PhotoRef struct {
	ID         int64
	AccessHash int64
}

type Photo struct {
	ID            int64
	OwnerID       int64
	FileID        int64
	AccessHash    int64
	FileReference []byte
	Date          int
	DCID          int
	Width         int
	Height        int
	Size          int64
	Sizes         []byte
	Thumb         []byte
	DeletedAt     sql.NullTime
}

type ExpiredPhoto struct {
	ID    int64
	Sizes []byte
}

func (s *Store) SaveUploadPart(ctx context.Context, ownerID, clientID int64, parts int) error {
	var status int
	err := s.DB.QueryRowContext(ctx,
		`SELECT status FROM files WHERE owner_id=? AND client_id=?`, ownerID, clientID).Scan(&status)
	switch {
	case err == nil && status != 0:
		return ErrUploadDone
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return err
	}
	_, err = s.DB.ExecContext(ctx,
		`INSERT INTO files (owner_id, client_id, parts) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE parts=IF(? > 0, ?, parts)`,
		ownerID, clientID, parts, parts, parts)
	return err
}

func (s *Store) GetUpload(ctx context.Context, ownerID, clientID int64) (*Upload, error) {
	var u Upload
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, client_id, parts, size, md5, path, status, created_at
		 FROM files WHERE owner_id=? AND client_id=?`, ownerID, clientID,
	).Scan(&u.ID, &u.OwnerID, &u.ClientID, &u.Parts, &u.Size, &u.MD5, &u.Path, &u.Status, &u.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *Store) CreatePhotoFromUpload(ctx context.Context, photoID, ownerID, clientID int64, parts int, size int64, md5sum string, accessHash int64, fileRef []byte, date, dc, width, height int, sizes, thumb []byte) (*Photo, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var fileID int64
	var status int
	err = tx.QueryRowContext(ctx,
		`SELECT id, status FROM files WHERE owner_id=? AND client_id=? FOR UPDATE`,
		ownerID, clientID).Scan(&fileID, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrUploadNotFound
	}
	if err != nil {
		return nil, err
	}
	if status != 0 {
		return nil, ErrUploadNotFound
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE files SET parts=?, size=?, md5=?, status=1 WHERE id=?`,
		parts, size, md5sum, fileID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO photos (id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		photoID, ownerID, fileID, accessHash, fileRef, date, dc, width, height, size, sizes, thumb); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			return nil, ErrPhotoIDConflict
		}
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE users SET profile_photo_id=?, profile_photo_dc=?, profile_photo_thumb=? WHERE id=?`,
		photoID, dc, thumb, ownerID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Photo{
		ID: photoID, OwnerID: ownerID, FileID: fileID, AccessHash: accessHash,
		FileReference: fileRef, Date: date, DCID: dc, Width: width, Height: height,
		Size: size, Sizes: sizes, Thumb: thumb,
	}, nil
}

func (s *Store) ClaimSuggestedPhoto(ctx context.Context, userID, photoID, accessHash int64, action int) (bool, error) {
	// claimed photo keep file_id positive
	res, err := s.DB.ExecContext(ctx,
		`UPDATE photos p SET p.owner_id=?, p.file_id=p.id
		 WHERE p.id=? AND p.access_hash=? AND p.owner_id<>? AND p.deleted_at IS NULL
		   AND NOT EXISTS (SELECT 1 FROM users u WHERE u.profile_photo_id=p.id)
		   AND EXISTS (SELECT 1 FROM messages m
		               WHERE m.media_kind='photo' AND m.media_id=p.id
		                 AND m.service_action=? AND m.to_id=?)`,
		userID, photoID, accessHash, userID, action, userID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) SetProfilePhoto(ctx context.Context, ownerID, photoID, accessHash int64) (*Photo, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var access int64
	var dc int
	var thumb []byte
	err = tx.QueryRowContext(ctx,
		`SELECT access_hash, dc_id, thumb FROM photos WHERE id=? AND owner_id=? AND deleted_at IS NULL FOR UPDATE`,
		photoID, ownerID).Scan(&access, &dc, &thumb)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrPhotoNotFound
	}
	if err != nil {
		return nil, err
	}
	if access != accessHash {
		return nil, ErrPhotoNotFound
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE users SET profile_photo_id=?, profile_photo_dc=?, profile_photo_thumb=? WHERE id=?`,
		photoID, dc, thumb, ownerID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return s.GetLivePhoto(ctx, photoID)
}


func (s *Store) DeleteCurrentProfilePhoto(ctx context.Context, ownerID int64) (int64, *User, *Photo, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	defer tx.Rollback()

	var current sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT profile_photo_id FROM users WHERE id=? FOR UPDATE`, ownerID).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, nil, sql.ErrNoRows
	}
	if err != nil {
		return 0, nil, nil, err
	}

	var removedID int64
	var nextID int64
	if current.Valid && current.Int64 != 0 {
		removedID = current.Int64
		if _, err := tx.ExecContext(ctx,
			`UPDATE photos SET deleted_at=NOW() WHERE id=? AND owner_id=? AND deleted_at IS NULL`,
			removedID, ownerID); err != nil {
			return 0, nil, nil, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM contact_avatars WHERE photo_id=?`, removedID); err != nil {
			return 0, nil, nil, err
		}
		var nextDC int
		var nextThumb []byte
		err := tx.QueryRowContext(ctx,
			`SELECT id, dc_id, thumb FROM photos WHERE owner_id=? AND deleted_at IS NULL AND file_id <> 0 ORDER BY date DESC, id DESC LIMIT 1 FOR UPDATE`,
			ownerID).Scan(&nextID, &nextDC, &nextThumb)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if _, err := tx.ExecContext(ctx,
				`UPDATE users SET profile_photo_id=0, profile_photo_dc=0, profile_photo_thumb=NULL WHERE id=?`, ownerID); err != nil {
				return 0, nil, nil, err
			}
		case err != nil:
			return 0, nil, nil, err
		default:
			if _, err := tx.ExecContext(ctx,
				`UPDATE users SET profile_photo_id=?, profile_photo_dc=?, profile_photo_thumb=? WHERE id=?`,
				nextID, nextDC, nextThumb, ownerID); err != nil {
				return 0, nil, nil, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, nil, err
	}
	u, err := s.GetUserByID(ctx, ownerID)
	if err != nil {
		return removedID, nil, nil, err
	}
	var next *Photo
	if nextID != 0 {
		next, err = s.GetLivePhoto(ctx, nextID)
		if err != nil {
			return removedID, u, nil, err
		}
	}
	return removedID, u, next, nil
}


func (s *Store) DeletePhotos(ctx context.Context, ownerID int64, refs []PhotoRef) ([]int64, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if len(refs) > 1000 {
		refs = refs[:1000]
	}
	seen := make(map[int64]struct{}, len(refs))
	ids := make([]any, 0, len(refs))
	for _, r := range refs {
		if r.ID == 0 {
			continue
		}
		if _, ok := seen[r.ID]; ok {
			continue
		}
		seen[r.ID] = struct{}{}
		ids = append(ids, r.ID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := append([]any{ownerID}, ids...)
	rows, err := tx.QueryContext(ctx,
		`SELECT id FROM photos WHERE owner_id=? AND deleted_at IS NULL AND id IN (`+placeholders+`) FOR UPDATE`,
		args...)
	if err != nil {
		return nil, err
	}
	var deleted []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		deleted = append(deleted, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(deleted) == 0 {
		return nil, nil
	}
	delPlace := strings.TrimSuffix(strings.Repeat("?,", len(deleted)), ",")
	delArgs := make([]any, 0, len(deleted))
	for _, id := range deleted {
		delArgs = append(delArgs, id)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE photos SET deleted_at=NOW() WHERE id IN (`+delPlace+`)`, delArgs...); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM contact_avatars WHERE photo_id IN (`+delPlace+`)`, delArgs...); err != nil {
		return nil, err
	}
	var current sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT profile_photo_id FROM users WHERE id=? FOR UPDATE`, ownerID).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if current.Valid && current.Int64 != 0 {
		removed := false
		for _, id := range deleted {
			if id == current.Int64 {
				removed = true
				break
			}
		}
		if removed {
			var nextID int64
			var nextDC int
			var nextThumb []byte
			err := tx.QueryRowContext(ctx,
				`SELECT id, dc_id, thumb FROM photos WHERE owner_id=? AND deleted_at IS NULL AND file_id <> 0 ORDER BY date DESC, id DESC LIMIT 1 FOR UPDATE`,
				ownerID).Scan(&nextID, &nextDC, &nextThumb)
			switch {
			case errors.Is(err, sql.ErrNoRows):
				if _, err := tx.ExecContext(ctx,
					`UPDATE users SET profile_photo_id=0, profile_photo_dc=0, profile_photo_thumb=NULL WHERE id=?`, ownerID); err != nil {
					return nil, err
				}
			case err != nil:
				return nil, err
			default:
				if _, err := tx.ExecContext(ctx,
					`UPDATE users SET profile_photo_id=?, profile_photo_dc=?, profile_photo_thumb=? WHERE id=?`,
					nextID, nextDC, nextThumb, ownerID); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return deleted, nil
}

func (s *Store) ListPhotos(ctx context.Context, ownerID int64, offset int, maxID int64, limit int) ([]Photo, int, error) {
	var total int
	if err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM photos WHERE owner_id=? AND deleted_at IS NULL AND file_id <> 0`, ownerID).Scan(&total); err != nil {
		return nil, 0, err
	}
	var rows *sql.Rows
	var err error
	if offset < 0 && maxID > 0 {
		rows, err = s.DB.QueryContext(ctx,
			`SELECT id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb
			 FROM photos WHERE owner_id=? AND deleted_at IS NULL AND file_id <> 0 AND id=? LIMIT ?`,
			ownerID, maxID, limit)
	} else {
		if offset < 0 {
			offset = 0
		}
		q := `SELECT id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb
			FROM photos WHERE owner_id=? AND deleted_at IS NULL AND file_id <> 0`
		args := []any{ownerID}
		if maxID > 0 {
			q += ` AND id < ?`
			args = append(args, maxID)
		}
		q += ` ORDER BY date DESC, id DESC LIMIT ? OFFSET ?`
		args = append(args, limit, offset)
		rows, err = s.DB.QueryContext(ctx, q, args...)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []Photo
	for rows.Next() {
		var p Photo
		if err := rows.Scan(&p.ID, &p.OwnerID, &p.FileID, &p.AccessHash, &p.FileReference,
			&p.Date, &p.DCID, &p.Width, &p.Height, &p.Size, &p.Sizes, &p.Thumb); err != nil {
			return nil, 0, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func (s *Store) GetLivePhoto(ctx context.Context, photoID int64) (*Photo, error) {
	var p Photo
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, file_id, access_hash, file_reference, date, dc_id, width, height, size, sizes, thumb
		 FROM photos WHERE id=? AND deleted_at IS NULL`, photoID,
	).Scan(&p.ID, &p.OwnerID, &p.FileID, &p.AccessHash, &p.FileReference,
		&p.Date, &p.DCID, &p.Width, &p.Height, &p.Size, &p.Sizes, &p.Thumb)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func (s *Store) ExpireUploads(ctx context.Context, before time.Time) ([]UploadKey, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT owner_id, client_id FROM files WHERE status=0 AND created_at < ? FOR UPDATE`, before)
	if err != nil {
		return nil, err
	}
	var keys []UploadKey
	for rows.Next() {
		var k UploadKey
		if err := rows.Scan(&k.OwnerID, &k.ClientID); err != nil {
			rows.Close()
			return nil, err
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(keys) == 0 {
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM files WHERE status=0 AND created_at < ?`, before); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return keys, nil
}

func (s *Store) ExpirePhotos(ctx context.Context, before time.Time) ([]ExpiredPhoto, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT id, file_id, sizes FROM photos
		 WHERE deleted_at IS NOT NULL AND deleted_at < ? FOR UPDATE`, before)
	if err != nil {
		return nil, err
	}
	var photos []ExpiredPhoto
	var photoIDs, fileIDs []any
	for rows.Next() {
		var p ExpiredPhoto
		var fileID int64
		if err := rows.Scan(&p.ID, &fileID, &p.Sizes); err != nil {
			rows.Close()
			return nil, err
		}
		photos = append(photos, p)
		photoIDs = append(photoIDs, p.ID)
		fileIDs = append(fileIDs, fileID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(photos) == 0 {
		return nil, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(photoIDs)), ",")
	if _, err := tx.ExecContext(ctx, `DELETE FROM photos WHERE id IN (`+ph+`)`, photoIDs...); err != nil {
		return nil, err
	}
	fh := strings.TrimSuffix(strings.Repeat("?,", len(fileIDs)), ",")
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM files WHERE id IN (`+fh+`) AND NOT EXISTS (SELECT 1 FROM photos WHERE file_id=files.id)`,
		fileIDs...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return photos, nil
}
