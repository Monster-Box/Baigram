package database

import (
	"context"
	"strings"
)

type LastSeenUpdate struct {
	UserID     int64
	LastSeenAt int
}

func (s *Store) UpdateLastSeen(ctx context.Context, userID int64, lastSeenAt int) error {
	if userID == 0 || lastSeenAt <= 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx, `UPDATE users SET last_seen_at=GREATEST(last_seen_at, ?) WHERE id=?`, lastSeenAt, userID)
	return err
}

func (s *Store) UpdateLastSeenBatch(ctx context.Context, updates []LastSeenUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	var b strings.Builder
	args := make([]any, 0, len(updates)*2+len(updates))
	b.WriteString(`UPDATE users SET last_seen_at = GREATEST(last_seen_at, CASE id`)
	for _, u := range updates {
		if u.UserID == 0 || u.LastSeenAt <= 0 {
			continue
		}
		b.WriteString(` WHEN ? THEN ?`)
		args = append(args, u.UserID, u.LastSeenAt)
	}
	b.WriteString(` END) WHERE id IN (`)
	first := true
	for _, u := range updates {
		if u.UserID == 0 || u.LastSeenAt <= 0 {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteByte('?')
		args = append(args, u.UserID)
	}
	b.WriteByte(')')
	if first {
		return nil
	}
	_, err := s.DB.ExecContext(ctx, b.String(), args...)
	return err
}
