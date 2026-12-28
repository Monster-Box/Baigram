package database

import (
	"context"
	"database/sql"
)

// return the list of document ids
func (s *Store) SavedMusicIDs(ctx context.Context, userID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx,
		`SELECT document_id FROM saved_music WHERE user_id=? ORDER BY sort_order, document_id`, userID)
	if err != nil {
		return nil, err //return error if query fail
	}
	defer rows.Close() // close rows

	ids := make([]int64, 0) // int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err() //return the list of doc ids
}

//save music for user
func (s *Store) SaveMusic(ctx context.Context, userID, documentID, afterID int64, unsave bool) error { // give userid,docmentid

	tx, err := s.DB.BeginTx(ctx, nil) //begin transaction
	if err != nil { //if error return
		return err
	}
	defer tx.Rollback()// rollback transaction if error

	rows, err := tx.QueryContext(ctx,
		`SELECT document_id FROM saved_music WHERE user_id=? ORDER BY sort_order, document_id FOR UPDATE`, userID)
	if err != nil { //if query fail
		return err// return error
	}
	ids := make([]int64, 0) //make a slice


	found := false      // check if document is already save

	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil { //扫描
			rows.Close()
			return err
		}
		if id == documentID { 
			found = true 
			continue // 跳过已保存的file_id
		}
		ids = append(ids, id) // 将文档id加到切片中
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	if unsave { //如果没有存
		if found {
			if _, err := tx.ExecContext(ctx, `DELETE FROM saved_music WHERE user_id=? AND document_id=?`, userID, documentID); err != nil {
				return err
			}
		}
	} else { //否则保存
		if afterID != 0 {
			anchor := -1 //anchor记录位置
			for i, id := range ids {
				if id == afterID {
					anchor = i // 找到afterID在切片中的位置
					break
				}
			}
			if anchor < 0 {
				return sql.ErrNoRows //如果afterID不存在，返回错误
			}
			ids = append(ids[:anchor+1], append([]int64{documentID}, ids[anchor+1:]...)...)
		} else {
			ids = append([]int64{documentID}, ids...)
		}
		if !found {
			if _, err := tx.ExecContext(ctx, `INSERT INTO saved_music (user_id, document_id, sort_order) VALUES (?,?,0)`, userID, documentID); err != nil {
				return err
			}
		}
	}

	for i, id := range ids {
		if _, err := tx.ExecContext(ctx, `UPDATE saved_music SET sort_order=? WHERE user_id=? AND document_id=?`, i, userID, id); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}

func (s *Store) SavedMusicOwners(ctx context.Context, documentID int64) ([]int64, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM saved_music WHERE document_id=?`, documentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var owners []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		owners = append(owners, id)
	}
	return owners, rows.Err()
}
