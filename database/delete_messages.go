package database

import (
	"context"
	"database/sql"
	"errors"
)

type DeleteMessagesResult struct {
	Deleted []int64
	LastPts map[int64]int
	Peers   []int64
}

func (s *Store) DeleteMessagesTx(ctx context.Context, actorID int64, ids []int64, revoke bool, date int) (*DeleteMessagesResult, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res := &DeleteMessagesResult{LastPts: map[int64]int{}}
	peerSeen := map[int64]bool{}
	for _, id := range ids {
		var fromID, toID int64
		err := tx.QueryRowContext(ctx, `SELECT from_id, to_id FROM messages WHERE id=? FOR UPDATE`, id).Scan(&fromID, &toID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if fromID != actorID && toID != actorID {
			continue
		}
		peerID := toID
		if actorID == toID {
			peerID = fromID
		}
		if revoke {
			if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, id); err != nil {
				return nil, err
			}
			participants := []int64{fromID}
			if toID != fromID {
				participants = append(participants, toID)
			}
			for _, uid := range participants {
				other := toID
				if uid == toID {
					other = fromID
				}
				pts, err := nextPtsTx(ctx, tx, uid, date)
				if err != nil {
					return nil, err
				}
				if err := appendUpdateTx(ctx, tx, uid, pts, date, UpdateKindDelete, id, other); err != nil {
					return nil, err
				}
				res.LastPts[uid] = pts
				if uid != actorID && !peerSeen[uid] {
					peerSeen[uid] = true
					res.Peers = append(res.Peers, uid)
				}
			}
		} else {
			if _, err := tx.ExecContext(ctx,
				`INSERT IGNORE INTO message_hidden (user_id, message_id) VALUES (?,?)`, actorID, id); err != nil {
				return nil, err
			}
			pts, err := nextPtsTx(ctx, tx, actorID, date)
			if err != nil {
				return nil, err
			}
			if err := appendUpdateTx(ctx, tx, actorID, pts, date, UpdateKindDelete, id, peerID); err != nil {
				return nil, err
			}
			res.LastPts[actorID] = pts
			if peerID != actorID && !peerSeen[peerID] {
				peerSeen[peerID] = true
				res.Peers = append(res.Peers, peerID)
			}
		}
		res.Deleted = append(res.Deleted, id)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}
