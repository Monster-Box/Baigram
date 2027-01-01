package database

import (
	"context"
)

func (s *Store) AdminSearchUsers(ctx context.Context, q string, limit, offset int) ([]User, error) {
	q = normalizeAdminSearchQ(q)
	limit = normalizeAdminLimit(limit)
	offset = normalizeAdminOffset(offset)
	if q == "" {
		return []User{}, nil
	}
	if offset > maxAdminOffset {
		return []User{}, nil
	}
	like := "%" + escapeLike(q) + "%"
	rows, err := s.DB.QueryContext(ctx, `
		SELECT id, phone, COALESCE(username,''), access_hash, first_name, last_name, bio,
		       birthday_day, birthday_month, birthday_year, profile_photo_id,
		       profile_photo_dc, profile_photo_thumb, last_seen_at, created_at, premium, deleted_at
		FROM users
		WHERE CAST(id AS CHAR) = ?
		   OR phone LIKE ?
		   OR COALESCE(username,'') LIKE ?
		   OR first_name LIKE ?
		   OR last_name LIKE ?
		ORDER BY id DESC
		LIMIT ? OFFSET ?`, q, like, like, like, like, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]User, 0, limit)
	for rows.Next() {
		var u User
		var deletedAt int64
		if err := rows.Scan(&u.ID, &u.Phone, &u.Username, &u.AccessHash, &u.FirstName,
			&u.LastName, &u.Bio, &u.BirthdayDay, &u.BirthdayMonth, &u.BirthdayYear,
			&u.ProfilePhotoID, &u.ProfilePhotoDC, &u.ProfilePhotoThumb, &u.LastSeenAt, &u.CreatedAt, &u.Premium, &deletedAt); err != nil {
			return nil, err
		}
		u.Deleted = deletedAt != 0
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
