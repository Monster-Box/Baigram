package database

import "context"

type ContactCard struct {
	ID        int64
	OwnerID   int64
	UserID    int64
	Phone     string
	FirstName string
	LastName  string
	Vcard     string
}

//创建联系人卡片
func (s *Store) CreateContactCard(ctx context.Context, c *ContactCard) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO contact_cards (id, owner_id, user_id, phone, first_name, last_name, vcard)
		 VALUES (?,?,?,?,?,?,?)`,
		c.ID, c.OwnerID, c.UserID, c.Phone, c.FirstName, c.LastName, c.Vcard)
	return err
}

//客户端获取联系人卡片
func (s *Store) GetContactCard(ctx context.Context, id int64) (*ContactCard, error) {
	c := &ContactCard{}
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, user_id, phone, first_name, last_name, vcard
		 FROM contact_cards WHERE id=?`, id,
	).Scan(&c.ID, &c.OwnerID, &c.UserID, &c.Phone, &c.FirstName, &c.LastName, &c.Vcard)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (s *Store) SetContactCardUser(ctx context.Context, id, userID int64) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE contact_cards SET user_id=? WHERE id=? AND user_id=0`, userID, id)
	return err
}
