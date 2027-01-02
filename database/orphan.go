package database

import (
	"context"
	"encoding/json"
	"time"
)

type OrphanDocument struct {
	ID     int64
	Thumbs []PhotoSize
}

type OrphanPhoto struct {
	ID    int64
	Sizes []byte
}

func (s *Store) DeleteOrphanDocuments(ctx context.Context, before time.Time, limit int) ([]OrphanDocument, error) {
	if limit <= 0 {
		limit = 100
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT d.id, d.thumbs FROM documents d
		 WHERE d.deleted_at IS NULL AND d.created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='document' AND m.media_id=d.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='document' AND m.reply_media_id=d.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='document' AND s.media_id=d.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='document' AND s.reply_media_id=d.id)
		   AND NOT EXISTS (SELECT 1 FROM custom_wallpapers cw WHERE cw.document_id=d.id)
		   AND NOT EXISTS (SELECT 1 FROM cloud_themes ct WHERE ct.document_id=d.id)
		 ORDER BY d.created_at LIMIT ? FOR UPDATE`, before, limit)
	if err != nil {
		return nil, err
	}
	var orphans []OrphanDocument
	ids := make([]any, 0, limit)
	for rows.Next() {
		var id int64
		var thumbsJSON []byte
		if err := rows.Scan(&id, &thumbsJSON); err != nil {
			rows.Close()
			return nil, err
		}
		var thumbs []PhotoSize
		if len(thumbsJSON) > 0 {
			_ = json.Unmarshal(thumbsJSON, &thumbs)
		}
		orphans = append(orphans, OrphanDocument{ID: id, Thumbs: thumbs})
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(orphans) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE documents SET deleted_at=NOW() WHERE id IN (`+placeholders(len(ids))+`)`, ids...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return orphans, nil
}

func (s *Store) DeleteOrphanPhotos(ctx context.Context, before time.Time, limit int) ([]OrphanPhoto, error) {
	if limit <= 0 {
		limit = 100
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		`SELECT p.id, p.sizes FROM photos p
		 WHERE p.deleted_at IS NULL AND p.file_id=0 AND p.created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='photo' AND m.media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='photo' AND m.reply_media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='photo' AND s.media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='photo' AND s.reply_media_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM basic_groups g WHERE g.photo_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM users u WHERE u.profile_photo_id=p.id)
		   AND NOT EXISTS (SELECT 1 FROM contact_avatars c WHERE c.photo_id=p.id)
		 ORDER BY p.created_at LIMIT ? FOR UPDATE`, before, limit)
	if err != nil {
		return nil, err
	}
	var orphans []OrphanPhoto
	ids := make([]any, 0, limit)
	for rows.Next() {
		var id int64
		var sizes []byte
		if err := rows.Scan(&id, &sizes); err != nil {
			rows.Close()
			return nil, err
		}
		orphans = append(orphans, OrphanPhoto{ID: id, Sizes: sizes})
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(orphans) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE photos SET deleted_at=NOW() WHERE id IN (`+placeholders(len(ids))+`)`, ids...); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return orphans, nil
}

func (s *Store) DeleteOrphanContactCards(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 100
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM contact_cards
		 WHERE created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='contact' AND m.media_id=contact_cards.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='contact' AND m.reply_media_id=contact_cards.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='contact' AND s.media_id=contact_cards.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='contact' AND s.reply_media_id=contact_cards.id)
		 LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) DeleteOrphanGeoPoints(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 100
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM geo_points
		 WHERE created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='geo' AND m.media_id=geo_points.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='geo' AND m.reply_media_id=geo_points.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='geo' AND s.media_id=geo_points.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='geo' AND s.reply_media_id=geo_points.id)
		 LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) DeleteOrphanVenues(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 100
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM venues
		 WHERE created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='venue' AND m.media_id=venues.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='venue' AND m.reply_media_id=venues.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='venue' AND s.media_id=venues.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='venue' AND s.reply_media_id=venues.id)
		 LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) DeleteOrphanDiceMedia(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 100
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM dice_media
		 WHERE created_at < ?
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='dice' AND m.media_id=dice_media.id)
		   AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='dice' AND m.reply_media_id=dice_media.id)
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='dice' AND s.media_id=dice_media.id AND s.state IN ('pending','dispatching'))
		   AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='dice' AND s.reply_media_id=dice_media.id AND s.state IN ('pending','dispatching'))
		 LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
func (s *Store) DeleteUnreferencedDiceMedia(ctx context.Context, id int64) error {
	_, err := s.DB.ExecContext(ctx, `DELETE FROM dice_media WHERE id = ? AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.media_kind='dice' AND m.media_id=dice_media.id) AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.reply_media_kind='dice' AND m.reply_media_id=dice_media.id) AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.media_kind='dice' AND s.media_id=dice_media.id AND s.state IN ('pending','dispatching')) AND NOT EXISTS (SELECT 1 FROM scheduled_messages s WHERE s.reply_media_kind='dice' AND s.reply_media_id=dice_media.id AND s.state IN ('pending','dispatching'))`, id)
	return err
}
