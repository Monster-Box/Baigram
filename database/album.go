package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrAlbumIntentConflict = errors.New("database: album intent conflict")
	errAlbumRace           = errors.New("database: album reservation race")
)

type AlbumReservationItem struct {
	RandomID   int64
	IntentHash []byte
}

func (s *Store) ReserveAlbumGroup(ctx context.Context, ownerID, peerID int64, items []AlbumReservationItem, proposedGroupedID int64) (int64, error) {
	if ownerID == 0 || peerID == 0 || len(items) == 0 || proposedGroupedID == 0 {
		return 0, fmt.Errorf("reserve album group: invalid request")
	}
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		groupedID, err := s.reserveAlbumGroupOnce(ctx, ownerID, peerID, items, proposedGroupedID)
		if err == nil {
			return groupedID, nil
		}
		if !errors.Is(err, errAlbumRace) && !isAlbumRetryErr(err) {
			return 0, err
		}
		lastErr = err
	}
	return 0, lastErr
}

//deadlock and lock wait timeout are safe to retry
func isAlbumRetryErr(err error) bool {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1213 || me.Number == 1205
	}
	return false
}

func (s *Store) reserveAlbumGroupOnce(ctx context.Context, ownerID, peerID int64, items []AlbumReservationItem, proposedGroupedID int64) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	args := make([]any, 0, len(items)+2)
	args = append(args, ownerID, peerID)
	for _, item := range items {
		args = append(args, item.RandomID)
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT random_id, intent_hash, grouped_id FROM album_group_reservations
		 WHERE owner_id=? AND peer_id=? AND random_id IN (`+placeholders(len(items))+`)
		 FOR UPDATE`, args...)
	if err != nil {
		return 0, err
	}
	type existingReservation struct {
		intent []byte
		group  int64
	}
	existing := make(map[int64]existingReservation, len(items))
	for rows.Next() {
		var randomID, groupedID int64
		var intent []byte
		if err := rows.Scan(&randomID, &intent, &groupedID); err != nil {
			rows.Close()
			return 0, err
		}
		existing[randomID] = existingReservation{intent: intent, group: groupedID}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	groupedID := int64(0)
	for _, item := range items {
		reservation, ok := existing[item.RandomID]
		if !ok {
			continue
		}
		if !bytes.Equal(reservation.intent, item.IntentHash) {
			return 0, ErrAlbumIntentConflict
		}
		if groupedID == 0 {
			groupedID = reservation.group
		} else if groupedID != reservation.group {
			return 0, ErrAlbumIntentConflict
		}
	}
	if groupedID == 0 {
		groupedID = proposedGroupedID
	}
	for _, item := range items {
		if _, ok := existing[item.RandomID]; ok {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO album_group_reservations (owner_id, peer_id, random_id, intent_hash, grouped_id)
			 VALUES (?,?,?,?,?)`,
			ownerID, peerID, item.RandomID, item.IntentHash, groupedID); err != nil {
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == 1062 {
				return 0, errAlbumRace
			}
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return groupedID, nil
}

func (s *Store) DeleteExpiredAlbumReservations(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM album_group_reservations WHERE created_at < ? ORDER BY created_at LIMIT ?`, before, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
