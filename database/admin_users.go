package database

import (
	"context"
	"strings"
)

func (s *Store) AdminSearchUsers(ctx context.Context, q string, limit, offset int) ([]User, error) {
	q = strings.TrimSpace(q)
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	like := "%" + escapeLike(q) + "%"
	rows, err := s.DB.QueryContext(ctx, `
		SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio,
		       birthday_day, birthday_month, birthday_year, profile_photo_id,
		       profile_photo_dc, profile_photo_thumb, last_seen_at, created_at
		FROM users
		WHERE ? = ''
		   OR phone LIKE ?
		   OR COALESCE(username,'') LIKE ?
		   OR CAST(id AS CHAR) = ?
		ORDER BY id DESC
		LIMIT ? OFFSET ?`, q, like, like, q, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]User, 0, limit)
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName,
			&u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear,
			&u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

func (s *Store) RecordAdminAction(ctx context.Context, adminID int64, adminUsername,
	action string, targetUserID int64, detail string) error {
	_, err := s.DB.ExecContext(ctx, `
		INSERT INTO admin_audit_logs
			(admin_id, admin_username, action, target_user_id, detail)
		VALUES (?,?,?,?,?)`,
		adminID, adminUsername, action, targetUserID, detail)
	return err
}
