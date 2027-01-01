package database

import (
	"context"
	"database/sql"
	"log/slog"
	"time"
)

// BasicGroupReadParticipant is one member's read receipt for a message.
type BasicGroupReadParticipant struct {
	UserID int64
	Date   int
}

// BasicGroupReadParticipants returns the earliest read time of every member
// other than senderID whose read boundary reached msgID. Read events older
// than the message are ignored so a later re-read cannot move the date.
func (s *Store) BasicGroupReadParticipants(ctx context.Context, groupID, msgID, senderID int64, msgDate int) ([]BasicGroupReadParticipant, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT e.user_id, MIN(e.read_at)
		 FROM basic_group_read_events e
		 JOIN basic_group_members bgm ON bgm.chat_id=e.group_id AND bgm.user_id=e.user_id
		 WHERE e.group_id=? AND e.max_id>=? AND e.user_id<>? AND e.read_at>=?
		 GROUP BY e.user_id
		 ORDER BY MIN(e.read_at), e.user_id`,
		groupID, msgID, senderID, msgDate)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]BasicGroupReadParticipant, 0)
	for rows.Next() {
		var p BasicGroupReadParticipant
		if err := rows.Scan(&p.UserID, &p.Date); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

const basicGroupReadEventBatch = 500

// RunBasicGroupReadEventSweeper also reclaims receipts for inactive groups.
// Pace full batches independently of the other janitors and back off when idle.
func (s *Store) RunBasicGroupReadEventSweeper(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		batchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		n, err := s.deleteExpiredBasicGroupReadEvents(batchCtx, time.Now().Unix())
		cancel()
		if ctx.Err() != nil {
			return
		}
		delay := time.Minute
		if err != nil {
			slog.Warn("database: expire basic group read events", "err", err)
		} else if n == basicGroupReadEventBatch {
			delay = 100 * time.Millisecond
		}
		timer.Reset(delay)
	}
}

func (s *Store) deleteExpiredBasicGroupReadEvents(ctx context.Context, now int64) (int64, error) {
	// A message exactly seven days old can still be queried. Its earliest
	// qualifying read_at can equal the cutoff.
	if now <= BasicGroupReadMarkExpireSeconds {
		return 0, nil
	}
	// READ COMMITTED avoids next-key locks on the gap where fresh events
	// arrive. Workers on other nodes skip locked rows until a later batch.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// LIMIT materializes the oldest keys first. Drive the delete from this
	// small set so the target table is only accessed by primary key. Use
	// the earlier clock so one fast node cannot expire receipts early.
	res, err := tx.ExecContext(ctx,
		`DELETE e FROM (
			SELECT group_id, user_id, max_id
			FROM basic_group_read_events FORCE INDEX (idx_read_at)
			WHERE read_at < LEAST(?, UNIX_TIMESTAMP()) - ?
			ORDER BY read_at
			LIMIT ? FOR UPDATE SKIP LOCKED
		) AS expired
		STRAIGHT_JOIN basic_group_read_events AS e USING (group_id, user_id, max_id)`,
		now, BasicGroupReadMarkExpireSeconds, basicGroupReadEventBatch)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return n, tx.Commit()
}
