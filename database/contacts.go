package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

type ContactEntry struct {
	UserID    int64
	Mutual    bool
	FirstName string
	LastName  string
}

type SavedContact struct {
	UserID    int64
	Phone     string
	FirstName string
	LastName  string
	Date      int
}

type ContactImport struct {
	UserID    int64
	FirstName string
	LastName  string
	Note      string
	Date      int
}

func (s *Store) ContactEntries(ctx context.Context, ownerID int64) ([]ContactEntry, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT c.contact_id, (r.owner_id IS NOT NULL), c.first_name, c.last_name
		 FROM user_contacts c
		 LEFT JOIN user_contacts r ON r.owner_id=c.contact_id AND r.contact_id=c.owner_id
		 WHERE c.owner_id=?
		 ORDER BY c.contact_id`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ContactEntry
	for rows.Next() {
		var e ContactEntry
		var mutual int
		if err := rows.Scan(&e.UserID, &mutual, &e.FirstName, &e.LastName); err != nil {
			return nil, err
		}
		e.Mutual = mutual != 0
		out = append(out, e)
	}
	return out, rows.Err()
}

//getcon name
func (s *Store) ContactAliases(ctx context.Context, ownerID int64, ids []int64) (map[int64][2]string, error) {
	out := make(map[int64][2]string, len(ids))
	const chunk = 500
	for start := 0; start < len(ids); start += chunk {
		end := start + chunk
		if end > len(ids) {
			end = len(ids)
		}
		part := ids[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(part)), ",")
		args := make([]any, 0, len(part)+1)
		args = append(args, ownerID)
		for _, id := range part {
			args = append(args, id)
		}
		rows, err := s.DB.QueryContext(ctx,
			`SELECT contact_id, first_name, last_name FROM user_contacts
			 WHERE owner_id=? AND contact_id IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			var first, last string
			if err := rows.Scan(&id, &first, &last); err != nil {
				rows.Close()
				return nil, err
			}
			if first != "" || last != "" {
				out[id] = [2]string{first, last}
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

func (s *Store) ContactIDs(ctx context.Context, ownerID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT contact_id FROM user_contacts WHERE owner_id=? ORDER BY contact_id`, ownerID)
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

func (s *Store) IsContact(ctx context.Context, ownerID, contactID int64) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx,
		`SELECT 1 FROM user_contacts WHERE owner_id=? AND contact_id=? LIMIT 1`, ownerID, contactID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) ContactSets(ctx context.Context, ownerID int64) (map[int64]struct{}, map[int64]struct{}, error) {
	forward := make(map[int64]struct{})
	reverse := make(map[int64]struct{})

	rows, err := s.DB.QueryContext(ctx,
		`SELECT contact_id FROM user_contacts WHERE owner_id=?`, ownerID)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, nil, err
		}
		forward[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, nil, err
	}
	rows.Close()

	rows, err = s.DB.QueryContext(ctx,
		`SELECT owner_id FROM user_contacts WHERE contact_id=?`, ownerID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, nil, err
		}
		reverse[id] = struct{}{}
	}
	return forward, reverse, rows.Err()
}

func (s *Store) UpsertContact(ctx context.Context, ownerID, contactID int64, first, last string, date int) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO user_contacts (owner_id, contact_id, first_name, last_name, date)
		 VALUES (?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE
		   first_name=IF(VALUES(first_name)<>'', VALUES(first_name), first_name),
		   last_name=IF(VALUES(last_name)<>'', VALUES(last_name), last_name)`,
		ownerID, contactID, first, last, date)
	return err
}

func (s *Store) SetContactNote(ctx context.Context, ownerID, contactID int64, note string) error {
	_, err := s.DB.ExecContext(ctx,
		`UPDATE user_contacts SET note=? WHERE owner_id=? AND contact_id=?`, note, ownerID, contactID)
	return err
}

func (s *Store) GetContactNote(ctx context.Context, ownerID, contactID int64) (string, error) {
	var note string
	err := s.DB.QueryRowContext(ctx,
		`SELECT note FROM user_contacts WHERE owner_id=? AND contact_id=?`, ownerID, contactID).Scan(&note)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return note, nil
}

type ContactBirthdayEntry struct {
	UserID int64
	Day    int
	Month  int
	Year   int
}

func (s *Store) ContactBirthdays(ctx context.Context, ownerID int64) ([]ContactBirthdayEntry, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT u.id, u.birthday_day, u.birthday_month, u.birthday_year
		 FROM user_contacts c JOIN users u ON u.id=c.contact_id
		 WHERE c.owner_id=? AND u.birthday_day<>0 AND u.birthday_month<>0
		 ORDER BY u.id`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ContactBirthdayEntry, 0, 16)
	for rows.Next() {
		var e ContactBirthdayEntry
		if err := rows.Scan(&e.UserID, &e.Day, &e.Month, &e.Year); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) SetContactAvatar(ctx context.Context, ownerID, targetID, photoID int64) error {
	if photoID == 0 {
		_, err := s.DB.ExecContext(ctx,
			`DELETE FROM contact_avatars WHERE owner_id=? AND target_id=?`, ownerID, targetID)
		return err
	}
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO contact_avatars (owner_id, target_id, photo_id, date) VALUES (?,?,?,?)
		 ON DUPLICATE KEY UPDATE photo_id=VALUES(photo_id), date=VALUES(date)`,
		ownerID, targetID, photoID, time.Now().Unix())
	return err
}

func (s *Store) GetContactAvatar(ctx context.Context, ownerID, targetID int64) (int64, bool, error) {
	var photoID int64
	err := s.DB.QueryRowContext(ctx,
		`SELECT photo_id FROM contact_avatars WHERE owner_id=? AND target_id=?`, ownerID, targetID).Scan(&photoID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if photoID == 0 {
		return 0, false, nil
	}
	return photoID, true, nil
}

func (s *Store) ContactAvatarIDs(ctx context.Context, ownerID int64) (map[int64]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT target_id, photo_id FROM contact_avatars WHERE owner_id=? AND photo_id<>0`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]int64)
	for rows.Next() {
		var targetID, photoID int64
		if err := rows.Scan(&targetID, &photoID); err != nil {
			return nil, err
		}
		out[targetID] = photoID
	}
	return out, rows.Err()
}

func (s *Store) SetBirthdaySuggestion(ctx context.Context, ownerID, targetID int64, day, month, year int) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO birthday_suggestions (owner_id, target_id, day, month, year, date) VALUES (?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE day=VALUES(day), month=VALUES(month), year=VALUES(year), date=VALUES(date)`,
		ownerID, targetID, day, month, year, time.Now().Unix())
	return err
}

func (s *Store) RemoveContact(ctx context.Context, ownerID, contactID int64) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`DELETE FROM user_contacts WHERE owner_id=? AND contact_id=?`, ownerID, contactID)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM contact_avatars WHERE owner_id=? AND target_id=?`, ownerID, contactID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM birthday_suggestions WHERE owner_id=? AND target_id=?`, ownerID, contactID); err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) SavedContacts(ctx context.Context, ownerID int64) ([]SavedContact, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT c.contact_id, u.phone, COALESCE(NULLIF(c.first_name,''), u.first_name),
		        COALESCE(NULLIF(c.last_name,''), u.last_name), c.date
		 FROM user_contacts c
		 JOIN users u ON u.id=c.contact_id
		 WHERE c.owner_id=?
		 ORDER BY c.contact_id`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SavedContact
	for rows.Next() {
		var c SavedContact
		if err := rows.Scan(&c.UserID, &c.Phone, &c.FirstName, &c.LastName, &c.Date); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) ImportContacts(ctx context.Context, ownerID int64, rows []ContactImport) error {
	if len(rows) == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO user_contacts (owner_id, contact_id, first_name, last_name, note, date)
		 VALUES (?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE
		   first_name=IF(VALUES(first_name)<>'', VALUES(first_name), first_name),
		   last_name=IF(VALUES(last_name)<>'', VALUES(last_name), last_name),
		   note=IF(VALUES(note)<>'', VALUES(note), note)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range rows {
		if _, err := stmt.ExecContext(ctx, ownerID, r.UserID,
			strings.TrimSpace(r.FirstName), strings.TrimSpace(r.LastName), r.Note, r.Date); err != nil {
			return err
		}
	}
	return tx.Commit()
}
