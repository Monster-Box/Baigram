package database

import "context"

type Venue struct {
	ID         int64
	OwnerID    int64
	AccessHash int64
	Lat        float64
	Lng        float64
	Title      string
	Address    string
	Provider   string
	VenueID    string
	VenueType  string
}

func (s *Store) CreateVenue(ctx context.Context, v *Venue) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO venues (id, owner_id, access_hash, lat, lng, title, address, provider, venue_id, venue_type)
		 VALUES (?,?,?,?,?,?,?,?,?,?)`,
		v.ID, v.OwnerID, v.AccessHash, v.Lat, v.Lng, v.Title, v.Address, v.Provider, v.VenueID, v.VenueType)
	return err
}

func (s *Store) GetVenue(ctx context.Context, id int64) (*Venue, error) {
	v := &Venue{}
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, access_hash, lat, lng, title, address, provider, venue_id, venue_type
		 FROM venues WHERE id=?`, id,
	).Scan(&v.ID, &v.OwnerID, &v.AccessHash, &v.Lat, &v.Lng, &v.Title, &v.Address, &v.Provider, &v.VenueID, &v.VenueType)
	if err != nil {
		return nil, err
	}
	return v, nil
}
