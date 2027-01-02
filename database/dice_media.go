package database

import "context"

func (s *Store) CreateDiceMedia(ctx context.Context, id int64, data []byte) error {
	_, err := s.DB.ExecContext(ctx, "INSERT INTO dice_media (id, data) VALUES (?, ?)", id, data)
	return err
}

func (s *Store) GetDiceMedia(ctx context.Context, id int64) ([]byte, error) {
	var data []byte
	err := s.DB.QueryRowContext(ctx, "SELECT data FROM dice_media WHERE id = ?", id).Scan(&data)
	return data, err
}

const MediaKindDice = "dice"
