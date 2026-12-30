package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
)

// dialog folders main and archive
const (
	FolderMain    = 0
	FolderArchive = 1
)

// update kinds for dialog state
// kind 6 message_id folder and pin bits
// kind 7 payload json peer folder list
// kind 8 message_id folder payload peer order
// kind 9 message_id folder and pin bits
// kind 10 message_id filter payload filter bytes
// kind 11 payload json filter order
// kind 12 folder list reload
// kind 13 message_id msg id, peer_id group id, payload pinned byte
const (
	UpdateKindDialogPin           = 6
	UpdateKindFolderPeer          = 7
	UpdateKindPinnedDialogs       = 8
	UpdateKindArchivePin          = 9
	UpdateKindDialogFilter        = 10
	UpdateKindDialogFilterOrder   = 11
	UpdateKindDialogFiltersReload = 12
	UpdateKindPinnedMessages      = 13
)

// no dialog with peer
var ErrDialogNotFound = errors.New("database: dialog not found")

// per user dialog state
type DialogMeta struct {
	PeerID   int64
	Pinned   bool
	PinnedAt int64
	FolderID int
}

// peer folder move
type DialogPeerUpdate struct {
	PeerID   int64
	FolderID int
}

func (s *Store) ensureDialogMetaSchema(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dialog_meta (
		owner_id BIGINT NOT NULL,
		peer_id BIGINT NOT NULL,
		pinned TINYINT NOT NULL DEFAULT 0,
		pinned_at BIGINT NOT NULL DEFAULT 0,
		folder_id INT NOT NULL DEFAULT 0,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
		PRIMARY KEY (owner_id, peer_id),
		KEY idx_pinned_order (owner_id, pinned, pinned_at),
		KEY idx_folder (owner_id, folder_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	return err
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func dialogExists(ctx context.Context, q queryRower, ownerID, peerID int64) (bool, error) {
	var one int
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{ownerID, peerID, peerID, ownerID, ownerID}
	args = append(args, afArgs...)
	err := q.QueryRowContext(ctx,
		`SELECT 1 FROM messages m
		 WHERE ((m.from_id=? AND m.to_id=?) OR (m.from_id=? AND m.to_id=?))`+hiddenFilter+af+` LIMIT 1`,
		args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// peer has visible dialog
func (s *Store) DialogExists(ctx context.Context, ownerID, peerID int64) (bool, error) {
	return dialogExists(ctx, s.DB, ownerID, peerID)
}

// dialog state defaults main unpinned
func (s *Store) GetDialogMeta(ctx context.Context, ownerID, peerID int64) (DialogMeta, error) {
	meta := DialogMeta{PeerID: peerID}
	var pinned int
	err := s.DB.QueryRowContext(ctx,
		`SELECT pinned, pinned_at, folder_id FROM dialog_meta WHERE owner_id=? AND peer_id=?`,
		ownerID, peerID).Scan(&pinned, &meta.PinnedAt, &meta.FolderID)
	if errors.Is(err, sql.ErrNoRows) {
		return meta, nil
	}
	if err != nil {
		return meta, err
	}
	meta.Pinned = pinned != 0
	return meta, nil
}

// batch load dialog state
func (s *Store) DialogMetas(ctx context.Context, ownerID int64, peerIDs []int64) (map[int64]DialogMeta, error) {
	out := make(map[int64]DialogMeta, len(peerIDs))
	if len(peerIDs) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(peerIDs)+1)
	args = append(args, ownerID)
	placeholders := ""
	for i, id := range peerIDs {
		if i > 0 {
			placeholders += ","
		}
		placeholders += "?"
		args = append(args, id)
	}
	rows, err := s.DB.QueryContext(ctx,
		`SELECT peer_id, pinned, pinned_at, folder_id FROM dialog_meta
		 WHERE owner_id=? AND peer_id IN (`+placeholders+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var m DialogMeta
		var pinned int
		if err := rows.Scan(&m.PeerID, &pinned, &m.PinnedAt, &m.FolderID); err != nil {
			return nil, err
		}
		m.Pinned = pinned != 0
		out[m.PeerID] = m
	}
	return out, rows.Err()
}

// pinned peers newest first
func (s *Store) PinnedDialogIDs(ctx context.Context, ownerID int64, folderID int) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT peer_id FROM dialog_meta
		 WHERE owner_id=? AND pinned=1 AND folder_id=?
		 ORDER BY pinned_at DESC, peer_id DESC`, ownerID, folderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// pin or unpin dialog
func (s *Store) SetDialogPinned(ctx context.Context, ownerID, peerID int64, pinned bool, date int) (DialogMeta, int, bool, error) {
	meta := DialogMeta{PeerID: peerID}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return meta, 0, false, err
	}
	defer func() { _ = tx.Rollback() }()

	ok, err := dialogExists(ctx, tx, ownerID, peerID)
	if err != nil {
		return meta, 0, false, err
	}
	if !ok {
		return meta, 0, false, ErrDialogNotFound
	}
	var pinnedNow int
	err = tx.QueryRowContext(ctx,
		`SELECT pinned, pinned_at, folder_id FROM dialog_meta WHERE owner_id=? AND peer_id=? FOR UPDATE`,
		ownerID, peerID).Scan(&pinnedNow, &meta.PinnedAt, &meta.FolderID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return meta, 0, false, err
	}
	meta.Pinned = pinnedNow != 0
	if meta.Pinned == pinned {
		if err := tx.Commit(); err != nil {
			return meta, 0, false, err
		}
		return meta, 0, false, nil
	}
	want := 0
	if pinned {
		want = 1
		var maxPinned int64
		if err := tx.QueryRowContext(ctx,
			`SELECT COALESCE(MAX(pinned_at),0) FROM dialog_meta WHERE owner_id=?`, ownerID).Scan(&maxPinned); err != nil {
			return meta, 0, false, err
		}
		meta.PinnedAt = int64(date)
		if meta.PinnedAt <= maxPinned {
			meta.PinnedAt = maxPinned + 1
		}
	} else {
		meta.PinnedAt = 0
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO dialog_meta (owner_id, peer_id, pinned, pinned_at, folder_id) VALUES (?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE pinned=VALUES(pinned), pinned_at=VALUES(pinned_at)`,
		ownerID, peerID, want, meta.PinnedAt, meta.FolderID); err != nil {
		return meta, 0, false, err
	}
	pts, err := nextPtsTx(ctx, tx, ownerID, date)
	if err != nil {
		return meta, 0, false, err
	}
	if err := appendUpdateTx(ctx, tx, ownerID, pts, date, UpdateKindDialogPin, int64(meta.FolderID)<<1|int64(want), peerID); err != nil {
		return meta, 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return meta, 0, false, err
	}
	meta.Pinned = pinned
	return meta, pts, true, nil
}

// move dialogs between main and archive
func (s *Store) SetPeerFolders(ctx context.Context, ownerID int64, peers []DialogPeerUpdate, date int) (int, []DialogPeerUpdate, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	changed := make([]DialogPeerUpdate, 0, len(peers))
	seen := make(map[int64]bool, len(peers))
	for _, p := range peers {
		if seen[p.PeerID] {
			continue
		}
		seen[p.PeerID] = true
		ok, err := dialogExists(ctx, tx, ownerID, p.PeerID)
		if err != nil {
			return 0, nil, err
		}
		if !ok {
			return 0, nil, ErrDialogNotFound
		}
		// no row means main folder
		cur := FolderMain
		hasRow := false
		err = tx.QueryRowContext(ctx,
			`SELECT folder_id FROM dialog_meta WHERE owner_id=? AND peer_id=? FOR UPDATE`,
			ownerID, p.PeerID).Scan(&cur)
		switch {
		case err == nil:
			hasRow = true
		case errors.Is(err, sql.ErrNoRows):
		default:
			return 0, nil, err
		}
		if cur == p.FolderID {
			continue
		}
		// folder move clears pin
		if hasRow {
			_, err = tx.ExecContext(ctx,
				`UPDATE dialog_meta SET folder_id=?, pinned=0, pinned_at=0 WHERE owner_id=? AND peer_id=?`,
				p.FolderID, ownerID, p.PeerID)
		} else {
			_, err = tx.ExecContext(ctx,
				`INSERT INTO dialog_meta (owner_id, peer_id, folder_id) VALUES (?,?,?)`,
				ownerID, p.PeerID, p.FolderID)
		}
		if err != nil {
			return 0, nil, err
		}
		changed = append(changed, p)
	}
	if len(changed) == 0 {
		if err := tx.Commit(); err != nil {
			return 0, nil, err
		}
		return 0, nil, nil
	}
	// one pts for batch
	pts, err := nextPtsTx(ctx, tx, ownerID, date)
	if err != nil {
		return 0, nil, err
	}
	payload, err := json.Marshal(changed)
	if err != nil {
		return 0, nil, err
	}
	if err := appendUpdateTxPayload(ctx, tx, ownerID, pts, date, UpdateKindFolderPeer, 0, 0, payload); err != nil {
		return 0, nil, err
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, err
	}
	return pts, changed, nil
}

// reorder pins in one folder
func (s *Store) ReorderDialogPins(ctx context.Context, ownerID int64, folderID int, order []int64, force bool, date int) (int, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback() }()

	type pinState struct {
		pinned   bool
		pinnedAt int64
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT peer_id, pinned, pinned_at FROM dialog_meta WHERE owner_id=? AND folder_id=? FOR UPDATE`, ownerID, folderID)
	if err != nil {
		return 0, false, err
	}
	existing := make(map[int64]pinState)
	for rows.Next() {
		var id int64
		var pinned int
		var at int64
		if err := rows.Scan(&id, &pinned, &at); err != nil {
			rows.Close()
			return 0, false, err
		}
		existing[id] = pinState{pinned: pinned != 0, pinnedAt: at}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, false, err
	}

	// current pinned order
	var currentPinned []int64
	var maxAt int64
	for id, st := range existing {
		if st.pinnedAt > maxAt {
			maxAt = st.pinnedAt
		}
		if st.pinned {
			currentPinned = append(currentPinned, id)
		}
	}
	sort.Slice(currentPinned, func(i, j int) bool {
		a, b := existing[currentPinned[i]], existing[currentPinned[j]]
		if a.pinnedAt != b.pinnedAt {
			return a.pinnedAt > b.pinnedAt
		}
		return currentPinned[i] > currentPinned[j]
	})
	orderMatches := len(currentPinned) == len(order)
	if orderMatches {
		for i := range order {
			if currentPinned[i] != order[i] {
				orderMatches = false
				break
			}
		}
	}
	if orderMatches {
		if err := tx.Commit(); err != nil {
			return 0, false, err
		}
		return 0, false, nil
	}

	if int64(date) > maxAt {
		maxAt = int64(date)
	}
	want := make(map[int64]int64, len(order))
	for i, id := range order {
		want[id] = maxAt + int64(len(order)-i)
	}
	lastPts := 0
	for _, id := range order {
		at := want[id]
		if st, ok := existing[id]; ok && st.pinned && st.pinnedAt == at {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO dialog_meta (owner_id, peer_id, pinned, pinned_at, folder_id) VALUES (?,?,1,?,?)
			 ON DUPLICATE KEY UPDATE pinned=1, pinned_at=VALUES(pinned_at), folder_id=VALUES(folder_id)`,
			ownerID, id, at, folderID); err != nil {
			return 0, false, err
		}
	}
	pts, err := nextPtsTx(ctx, tx, ownerID, date)
	if err != nil {
		return 0, false, err
	}
	payload, err := json.Marshal(order)
	if err != nil {
		return 0, false, err
	}
	if err := appendUpdateTxPayload(ctx, tx, ownerID, pts, date, UpdateKindPinnedDialogs, int64(folderID), 0, payload); err != nil {
		return 0, false, err
	}
	lastPts = pts
	if force {
		inOrder := make(map[int64]bool, len(order))
		for _, id := range order {
			inOrder[id] = true
		}
		for id, st := range existing {
			if !st.pinned || inOrder[id] {
				continue
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE dialog_meta SET pinned=0, pinned_at=0 WHERE owner_id=? AND peer_id=?`, ownerID, id); err != nil {
				return 0, false, err
			}
			pts, err := nextPtsTx(ctx, tx, ownerID, date)
			if err != nil {
				return 0, false, err
			}
			if err := appendUpdateTx(ctx, tx, ownerID, pts, date, UpdateKindDialogPin, int64(folderID)<<1, id); err != nil {
				return 0, false, err
			}
			lastPts = pts
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return lastPts, true, nil
}

// folder page filter
type DialogListFilter struct {
	FolderID      int
	ExcludePinned bool
	OffsetID      int64
	OffsetDate    int64
	Limit         int
}

// dialog tops in folder newest first
func (s *Store) GetDialogsPageFiltered(ctx context.Context, userID int64, f DialogListFilter) ([]Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m2")
	groupCond := basicGroupPeerCond("m2")
	q := `SELECT ` + messageCols + ` FROM messages m
		JOIN (
			SELECT CASE WHEN ` + groupCond + ` THEN m2.to_id WHEN m2.from_id=? THEN m2.to_id ELSE m2.from_id END AS peer, MAX(m2.id) AS mid
			FROM messages m2
			WHERE (
				((m2.from_id=? OR m2.to_id=?) AND NOT (` + groupCond + `))
				OR (` + groupCond + ` AND EXISTS (
					SELECT 1 FROM basic_group_members bgm JOIN basic_groups bg ON bg.id=bgm.chat_id
					WHERE bgm.chat_id=m2.to_id AND bgm.user_id=? AND m2.id>=bgm.available_min_id AND ` + basicGroupViewAllowed + `))
			)` + hiddenFilterM2 + af + `
			GROUP BY peer
		) t ON m.id=t.mid
		LEFT JOIN dialog_meta dm ON dm.owner_id=? AND dm.peer_id=t.peer
		WHERE 1=1`
	args := []any{userID, userID, userID, userID, userID}
	args = append(args, afArgs...)
	args = append(args, userID)
	if f.FolderID == FolderMain {
		q += ` AND (dm.folder_id IS NULL OR dm.folder_id=0)`
	} else {
		q += ` AND dm.folder_id=?`
		args = append(args, f.FolderID)
	}
	if f.ExcludePinned {
		q += ` AND (dm.pinned IS NULL OR dm.pinned=0)`
	}
	// id cursor wins over date cursor
	if f.OffsetID > 0 {
		q += ` AND m.id < ?`
		args = append(args, f.OffsetID)
	} else if f.OffsetDate > 0 {
		q += ` AND m.date < ?`
		args = append(args, f.OffsetDate)
	}
	q += ` ORDER BY m.id DESC LIMIT ?`
	args = append(args, f.Limit)
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// count dialogs in folder
func (s *Store) CountDialogsFiltered(ctx context.Context, userID int64, folderID int, excludePinned bool) (int, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	q := `SELECT COUNT(*) FROM (
			SELECT CASE WHEN m.from_id=? THEN m.to_id ELSE m.from_id END AS peer
			FROM messages m
			LEFT JOIN dialog_meta dm ON dm.owner_id=? AND dm.peer_id=(CASE WHEN m.from_id=? THEN m.to_id ELSE m.from_id END)
			WHERE (m.from_id=? OR m.to_id=?)` + hiddenFilter + af + `
			AND NOT (m.to_id <= -1000000000 AND m.to_id > -1000000000000)
			AND ` + folderCondition(folderID) + (func() string {
		if excludePinned {
			return ` AND (dm.pinned IS NULL OR dm.pinned=0)`
		}
		return ""
	})() + `
			GROUP BY peer) x`
	args := []any{userID, userID, userID, userID, userID, userID}
	args = append(args, afArgs...)
	if folderID != FolderMain {
		args = append(args, folderID)
	}
	var n int
	err := s.DB.QueryRowContext(ctx, q, args...).Scan(&n)
	return n, err
}

// UnreadByPeer unread incoming count per peer
func (s *Store) UnreadByPeer(ctx context.Context, viewerID int64) (map[int64]int, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{viewerID, viewerID, viewerID, viewerID}
	args = append(args, afArgs...)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT m.from_id, COUNT(*) FROM messages m
		 LEFT JOIN dialog_read dr ON dr.owner_id=? AND dr.peer_id=m.from_id
		 WHERE m.to_id=? AND m.from_id<>? AND m.id > COALESCE(dr.read_inbox_max_id,0)
		   AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)`+af+`
		 GROUP BY m.from_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]int)
	for rows.Next() {
		var peerID int64
		var n int
		if err := rows.Scan(&peerID, &n); err != nil {
			return nil, err
		}
		out[peerID] = n
	}
	return out, rows.Err()
}

// latest message per peer all folders
func (s *Store) AllDialogTops(ctx context.Context, userID int64, limit int) ([]Message, error) {
	af, afArgs := messageAuthKeyFilter(ctx, "m2")
	q := `SELECT ` + messageCols + ` FROM messages m
		JOIN (
			SELECT CASE WHEN from_id=? THEN to_id ELSE from_id END AS peer, MAX(id) AS mid
			FROM messages m2
			WHERE (from_id=? OR to_id=?)` + hiddenFilterM2 + af + `
			GROUP BY peer
		) t ON m.id=t.mid
		ORDER BY m.id DESC`
	args := []any{userID, userID, userID, userID}
	args = append(args, afArgs...)
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// unread peers and messages in archive
func (s *Store) CountArchiveUnread(ctx context.Context, userID int64) (int, int, error) {
	var peers, messages int
	af, afArgs := messageAuthKeyFilter(ctx, "m")
	args := []any{userID, userID, userID, userID, userID, userID}
	args = append(args, afArgs...)
	err := s.DB.QueryRowContext(ctx,
		`SELECT COUNT(DISTINCT m.from_id), COUNT(*) FROM messages m
		 JOIN dialog_meta dm ON dm.owner_id=? AND dm.peer_id=m.from_id AND dm.folder_id=1
		 LEFT JOIN dialog_read dr ON dr.owner_id=? AND dr.peer_id=m.from_id
		 WHERE m.to_id=? AND m.id > COALESCE(dr.read_inbox_max_id,0)
		   AND EXISTS (SELECT 1 FROM messages x WHERE ((x.from_id=? AND x.to_id=m.from_id) OR (x.from_id=m.from_id AND x.to_id=?)))
		   AND NOT EXISTS (SELECT 1 FROM message_hidden h WHERE h.user_id=? AND h.message_id=m.id)`+af,
		args...).Scan(&peers, &messages)
	if err != nil {
		return 0, 0, err
	}
	return peers, messages, nil
}

func folderCondition(folderID int) string {
	if folderID == FolderMain {
		return `(dm.folder_id IS NULL OR dm.folder_id=0)`
	}
	return `dm.folder_id=?`
}
