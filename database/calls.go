package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

type CallRecord struct {
	CallID     int64
	AccessHash int64
	CallerID   int64
	CalleeID   int64
	Video      bool
	Duration   int
	Date       int
	StartDate  int
	EndedAt    int64
}

type CallRating struct {
	CallID         int64
	UserID         int64
	PeerID         int64
	Rating         int
	Comment        string
	UserInitiative bool
	Video          bool
	Duration       int
	CallDate       int
}

type CallRatingItem struct {
	ID            int64
	CallID        int64
	UserID        int64
	UserPhone     string
	UserUsername  string
	UserFirstName string
	UserLastName  string
	PeerID        int64
	PeerPhone     string
	PeerUsername  string
	PeerFirstName string
	PeerLastName  string
	Rating        int
	Comment       string
	Video         bool
	Duration      int
	CallDate      int64
	CreatedAt     int64
	UpdatedAt     int64
}

func (s *Store) SaveCallRecord(ctx context.Context, rec CallRecord) error {
	video := 0
	if rec.Video {
		video = 1
	}
	if rec.EndedAt == 0 {
		rec.EndedAt = time.Now().Unix()
	}
	_, err := s.DB.ExecContext(ctx, `
		INSERT INTO call_records (call_id, access_hash, caller_id, callee_id, video, duration, date, start_date, ended_at)
		VALUES (?,?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE
			access_hash=VALUES(access_hash), caller_id=VALUES(caller_id), callee_id=VALUES(callee_id),
			video=VALUES(video), duration=VALUES(duration), date=VALUES(date),
			start_date=VALUES(start_date), ended_at=VALUES(ended_at)`,
		rec.CallID, rec.AccessHash, rec.CallerID, rec.CalleeID, video, rec.Duration, rec.Date, rec.StartDate, rec.EndedAt)
	return err
}

func (s *Store) FindCallRecord(ctx context.Context, callID, accessHash int64) (CallRecord, bool, error) {
	var rec CallRecord
	var video int
	err := s.DB.QueryRowContext(ctx, `
		SELECT call_id, access_hash, caller_id, callee_id, video, duration, date, start_date, ended_at
		FROM call_records WHERE call_id=? AND access_hash=?`, callID, accessHash,
	).Scan(&rec.CallID, &rec.AccessHash, &rec.CallerID, &rec.CalleeID, &video, &rec.Duration, &rec.Date, &rec.StartDate, &rec.EndedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return CallRecord{}, false, nil
	}
	if err != nil {
		return CallRecord{}, false, err
	}
	rec.Video = video != 0
	return rec, true, nil
}

func (s *Store) SaveCallRating(ctx context.Context, r CallRating) error {
	now := time.Now().Unix()
	userInitiative := 0
	if r.UserInitiative {
		userInitiative = 1
	}
	video := 0
	if r.Video {
		video = 1
	}
	_, err := s.DB.ExecContext(ctx, `
		INSERT INTO call_ratings
			(call_id, user_id, peer_id, rating, comment, user_initiative, video, duration, call_date, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE
			peer_id=VALUES(peer_id), rating=VALUES(rating), comment=VALUES(comment),
			user_initiative=VALUES(user_initiative), video=VALUES(video),
			duration=VALUES(duration), call_date=VALUES(call_date), updated_at=VALUES(updated_at)`,
		r.CallID, r.UserID, r.PeerID, r.Rating, r.Comment, userInitiative, video, r.Duration, r.CallDate, now, now)
	return err
}

func callRatingFilter(q string) (string, []any) {
	raw := strings.TrimSpace(q)
	q = normalizeAdminSearchQ(q)
	if raw != "" && q == "" {
		return "1=0", nil
	}
	like := "%" + escapeLike(q) + "%"
	where := `? = ''
		OR CAST(r.call_id AS CHAR) = ?
		OR CAST(r.user_id AS CHAR) = ?
		OR COALESCE(u.username,'') LIKE ?
		OR COALESCE(u.phone,'') LIKE ?
		OR COALESCE(u.first_name,'') LIKE ?
		OR COALESCE(u.last_name,'') LIKE ?
		OR COALESCE(p.username,'') LIKE ?
		OR COALESCE(p.phone,'') LIKE ?
		OR COALESCE(p.first_name,'') LIKE ?
		OR COALESCE(p.last_name,'') LIKE ?
		OR r.comment LIKE ?`
	return where, []any{q, q, q, like, like, like, like, like, like, like, like, like}
}

func (s *Store) AdminListCallRatings(ctx context.Context, q string, limit, offset int) ([]CallRatingItem, error) {
	limit = normalizeAdminLimit(limit)
	offset = normalizeAdminOffset(offset)
	if offset > maxAdminOffset {
		return []CallRatingItem{}, nil
	}
	where, args := callRatingFilter(q)
	query := `
		SELECT r.id, r.call_id, r.user_id,
		       COALESCE(u.phone,''), COALESCE(u.username,''), COALESCE(u.first_name,''), COALESCE(u.last_name,''),
		       r.peer_id,
		       COALESCE(p.phone,''), COALESCE(p.username,''), COALESCE(p.first_name,''), COALESCE(p.last_name,''),
		       r.rating, r.comment, r.video, r.duration, r.call_date, r.created_at, r.updated_at
		FROM call_ratings r
		LEFT JOIN users u ON u.id=r.user_id
		LEFT JOIN users p ON p.id=r.peer_id
		WHERE ` + where + `
		ORDER BY r.created_at DESC, r.id DESC
		LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]CallRatingItem, 0, limit)
	for rows.Next() {
		var it CallRatingItem
		var video int
		if err := rows.Scan(&it.ID, &it.CallID, &it.UserID,
			&it.UserPhone, &it.UserUsername, &it.UserFirstName, &it.UserLastName,
			&it.PeerID,
			&it.PeerPhone, &it.PeerUsername, &it.PeerFirstName, &it.PeerLastName,
			&it.Rating, &it.Comment, &video, &it.Duration, &it.CallDate, &it.CreatedAt, &it.UpdatedAt); err != nil {
			return nil, err
		}
		it.Video = video != 0
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) AdminCallRatingStats(ctx context.Context, q string) (int, float64, error) {
	where, args := callRatingFilter(q)
	var count int
	var avg float64
	err := s.DB.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(AVG(r.rating), 0)
		FROM call_ratings r
		LEFT JOIN users u ON u.id=r.user_id
		LEFT JOIN users p ON p.id=r.peer_id
		WHERE `+where, args...).Scan(&count, &avg)
	return count, avg, err
}

func normalizeAdminSearchQ(q string) string {
	q = strings.ToValidUTF8(q, "")
	q = strings.TrimSpace(q)
	runes := []rune(q)
	if len(runes) > 128 {
		q = string(runes[:128])
	}
	return q
}

func normalizeAdminLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	if limit > 101 {
		return 101
	}
	return limit
}

func normalizeAdminOffset(offset int) int {
	if offset < 0 {
		return 0
	}
	return offset
}

const maxAdminOffset = 100000

// SearchPhoneCallMessages returns private phone-call service messages visible
// to userID, newest first. peerID==0 searches every private conversation.
// missedOnly keeps only incoming calls whose discard reason is "missed".
func (s *Store) SearchPhoneCallMessages(ctx context.Context, userID, peerID int64, query string, missedOnly bool, offsetID, maxID, minID int64, addOffset, limit int) (int, []Message, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	base := ` FROM messages m`
	args := make([]any, 0, 16)
	base += ` WHERE m.service_action=? AND m.to_id>-1000000000 AND (m.from_id=? OR m.to_id=?)`
	args = append(args, ServiceActionPhoneCall, userID, userID)
	if peerID > 0 {
		base += ` AND ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`
		args = append(args, userID, peerID, peerID, userID)
	}
	if missedOnly {
		// action_int layout: bit0 video, bits1-4 discard reason, bits5+ duration.
		base += ` AND m.to_id=? AND m.from_id<>? AND ((m.action_int >> 1) & 15) = 1`
		args = append(args, userID, userID)
	}
	if query != "" {
		base += ` AND m.text LIKE ?`
		args = append(args, "%"+escapeLike(query)+"%")
	}
	if maxID > 0 {
		base += ` AND m.id<=?`
		args = append(args, maxID)
	}
	if minID > 0 {
		base += ` AND m.id>=?`
		args = append(args, minID)
	}
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	base += hiddenFilter + af
	args = append(args, userID)
	args = append(args, afArgs...)

	// Total count ignores the offset_id paging anchor, matching Telegram's
	// search count semantics.
	var total int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*)`+base, args...).Scan(&total); err != nil {
		return 0, nil, err
	}
	pageBase := base
	pageArgs := append([]any{}, args...)
	if offsetID > 0 {
		pageBase += ` AND m.id<?`
		pageArgs = append(pageArgs, offsetID)
	}
	pageArgs = append(pageArgs, limit)
	q := `SELECT ` + messageColsM + pageBase + ` ORDER BY m.id DESC LIMIT ?`
	if addOffset > 0 {
		q += ` OFFSET ?`
		pageArgs = append(pageArgs, addOffset)
	}
	rows, err := s.DB.QueryContext(ctx, q, pageArgs...)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return 0, nil, err
	}
	return total, msgs, nil
}
