package database

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	presenceOnlineTTL     = 5 * time.Minute
	presenceLastActiveTTL = 30 * 24 * time.Hour
	presenceOfflineTTL    = 30 * 24 * time.Hour
)

type PresenceState struct {
	Online          bool
	ExplicitOffline bool
	LastActive      int
}

func presenceKey(kind string, userID int64) string {
	return "presence:" + kind + ":" + strconv.FormatInt(userID, 10)
}

func (s *Store) MarkOnline(ctx context.Context, userID int64) error {
	if s.Redis == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	now := time.Now().Unix()
	pipe := s.Redis.Pipeline()
	pipe.Set(ctx, presenceKey("online", userID), now, presenceOnlineTTL)
	pipe.Set(ctx, presenceKey("last_active", userID), now, presenceLastActiveTTL)
	pipe.Del(ctx, presenceKey("offline", userID))
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) SetOffline(ctx context.Context, userID int64) error {
	if s.Redis == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	now := time.Now().Unix()
	pipe := s.Redis.Pipeline()
	pipe.Del(ctx, presenceKey("online", userID))
	pipe.Set(ctx, presenceKey("offline", userID), now, presenceOfflineTTL)
	pipe.Set(ctx, presenceKey("last_active", userID), now, presenceLastActiveTTL)
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) ClearOffline(ctx context.Context, userID int64) error {
	if s.Redis == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return s.Redis.Del(ctx, presenceKey("offline", userID)).Err()
}

func (s *Store) Presence(ctx context.Context, userID int64) PresenceState {
	if s.Redis == nil {
		return PresenceState{}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	pipe := s.Redis.Pipeline()
	online := pipe.Exists(ctx, presenceKey("online", userID))
	offline := pipe.Exists(ctx, presenceKey("offline", userID))
	last := pipe.Get(ctx, presenceKey("last_active", userID))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return PresenceState{}
	}
	var st PresenceState
	st.Online = online.Val() > 0
	st.ExplicitOffline = offline.Val() > 0
	if v, err := last.Int64(); err == nil {
		st.LastActive = int(v)
	}
	return st
}

func (s *Store) ConversationPeers(ctx context.Context, userID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT DISTINCT CASE WHEN from_id=? THEN to_id ELSE from_id END AS peer
		 FROM messages WHERE from_id=? OR to_id=?`, userID, userID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var peer int64
		if err := rows.Scan(&peer); err != nil {
			return nil, err
		}
		if peer != 0 && peer != userID {
			out = append(out, peer)
		}
	}
	return out, rows.Err()
}
