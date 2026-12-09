package database

import "context"

func (s *Store) PinMessage(ctx context.Context, ownerID, peerID, msgID int64) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO message_pins (owner_id, peer_id, msg_id) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE peer_id=VALUES(peer_id)`,
		ownerID, peerID, msgID)
	return err
}

func (s *Store) UnpinMessage(ctx context.Context, ownerID, peerID, msgID int64) (bool, error) {
	res, err := s.DB.ExecContext(ctx,
		`DELETE FROM message_pins WHERE owner_id=? AND peer_id=? AND msg_id=?`,
		ownerID, peerID, msgID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) PinnedMessageIDs(ctx context.Context, ownerID, peerID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT msg_id FROM message_pins WHERE owner_id=? AND peer_id=? ORDER BY msg_id DESC`,
		ownerID, peerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Store) TopPinnedMessageID(ctx context.Context, ownerID, peerID int64) (int64, error) {
	ids, err := s.PinnedMessageIDs(ctx, ownerID, peerID)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	return ids[0], nil
}

func (s *Store) UnpinAllMessages(ctx context.Context, ownerID, peerID int64) ([]int64, error) {
	ids, err := s.PinnedMessageIDs(ctx, ownerID, peerID)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	if _, err := s.DB.ExecContext(ctx,
		`DELETE FROM message_pins WHERE owner_id=? AND peer_id=?`, ownerID, peerID); err != nil {
		return nil, err
	}
	return ids, nil
}
