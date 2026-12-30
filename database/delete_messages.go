package database

import (
	"context"
	"database/sql"
	"errors"
)

type DeleteMessagesResult struct {
	Deleted []int64
	// LastPts is the final pts per user (including read corrections).
	LastPts map[int64]int
	// DeletePts is the last delete-event pts per user, before read corrections.
	DeletePts       map[int64]int
	Peers           []int64
	ReadCorrections []ExpiredReadCorrection
}

func (s *Store) DeleteMessagesTx(ctx context.Context, actorID int64, ids []int64, revoke bool, date int) (*DeleteMessagesResult, error) {
	var res *DeleteMessagesResult
	err := retryOnLockConflict(ctx, 3, func() error {
		var derr error
		res, derr = s.deleteMessagesTxOnce(ctx, actorID, ids, revoke, date)
		return derr
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *Store) deleteMessagesTxOnce(ctx context.Context, actorID int64, ids []int64, revoke bool, date int) (*DeleteMessagesResult, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res := &DeleteMessagesResult{LastPts: map[int64]int{}, DeletePts: map[int64]int{}}
	peerSeen := map[int64]bool{}
	deletedUnread := make(map[unreadCorrKey]map[int64]bool)
	markIncomingUnread := func(ownerID, senderID, id int64) error {
		// unread info
		var hidden int
		herr := tx.QueryRowContext(ctx,
			`SELECT 1 FROM message_hidden WHERE user_id=? AND message_id=?`, ownerID, id).Scan(&hidden)
		if herr != nil && !errors.Is(herr, sql.ErrNoRows) {
			return herr
		}
		if herr == nil {
			return nil
		}
		//消息仅限于通过所有者已不再持有的授权密钥，那么它对所有设备而言都是不可见的，且不应被计入未读消息
		var visible int
		verr := tx.QueryRowContext(ctx,
			`SELECT 1 FROM messages m WHERE m.id=? AND `+visibleForAnyAuthorizationCond("m"),
			id, ownerID).Scan(&visible)
		if verr != nil && !errors.Is(verr, sql.ErrNoRows) {
			return verr
		}
		if errors.Is(verr, sql.ErrNoRows) {
			return nil
		}
		var readMax int64
		rerr := tx.QueryRowContext(ctx,
			`SELECT read_inbox_max_id FROM dialog_read WHERE owner_id=? AND peer_id=?`,
			ownerID, senderID).Scan(&readMax)
		if rerr != nil && !errors.Is(rerr, sql.ErrNoRows) {
			return rerr
		}
		if id <= readMax {
			return nil
		}
		k := unreadCorrKey{user: ownerID, peer: senderID}
		if deletedUnread[k] == nil {
			deletedUnread[k] = make(map[int64]bool)
		}
		deletedUnread[k][id] = true
		return nil
	}
	for _, id := range ids {
		var fromID, toID int64
		err := tx.QueryRowContext(ctx, `SELECT from_id, to_id FROM messages WHERE id=? FOR UPDATE`, id).Scan(&fromID, &toID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if isBasicGroupPeerID(toID) {
			// Basic group messages are deleted through the group path.
			continue
		}
		if fromID != actorID && toID != actorID {
			continue
		}
		//对于当前会话而言 不可见的消息即视为不存在
		invisible, verr := messageInvisibleForAuthKey(ctx, tx, id, MessageAuthKey(ctx))
		if verr != nil {
			return nil, verr
		}
		if invisible {
			continue
		}
		peerID := toID
		if actorID == toID {
			peerID = fromID
		}
		if revoke {
			if fromID != toID {
				if err := markIncomingUnread(toID, fromID, id); err != nil {
					return nil, err
				}
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, id); err != nil {
				return nil, err
			}
			// getDifference updates for all participants
			// 针对某些设备的不可见消息，，抑制针对这些设备的删除事件
			participants := []int64{fromID}
			if toID != fromID {
				participants = append(participants, toID)
			}
			if len(participants) == 2 && participants[0] > participants[1] {
				participants[0], participants[1] = participants[1], participants[0]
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
				res.DeletePts[uid] = pts
				if uid != actorID && !peerSeen[uid] {
					peerSeen[uid] = true
					res.Peers = append(res.Peers, uid)
				}
			}
		} else {
			if actorID == toID && fromID != toID {
				if err := markIncomingUnread(actorID, fromID, id); err != nil {
					return nil, err
				}
			}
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
			res.DeletePts[actorID] = pts
			if peerID != actorID && !peerSeen[peerID] {
				peerSeen[peerID] = true
				res.Peers = append(res.Peers, peerID)
			}
		}
		res.Deleted = append(res.Deleted, id)
	}
	if len(deletedUnread) > 0 {
		corrections, err := applyDeletedUnreadCorrectionsTx(ctx, tx, deletedUnread, date)
		if err != nil {
			return nil, err
		}
		res.ReadCorrections = corrections
		for _, c := range corrections {
			res.LastPts[c.UserID] = c.Pts
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}
