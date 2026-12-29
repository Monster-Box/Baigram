package database

import "context"

type GeoPoint struct {
	ID             int64
	OwnerID        int64
	AccessHash     int64
	Lat            float64
	Lng            float64
	AccuracyRadius int
}

func (s *Store) CreateGeoPoint(ctx context.Context, g *GeoPoint) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO geo_points (id, owner_id, access_hash, lat, lng, accuracy_radius)
		 VALUES (?,?,?,?,?,?)`,
		g.ID, g.OwnerID, g.AccessHash, g.Lat, g.Lng, g.AccuracyRadius)
	return err
}

func (s *Store) GetGeoPoint(ctx context.Context, id int64) (*GeoPoint, error) {
	g := &GeoPoint{}
	err := s.DB.QueryRowContext(ctx,
		`SELECT id, owner_id, access_hash, lat, lng, accuracy_radius
		 FROM geo_points WHERE id=?`, id,
	).Scan(&g.ID, &g.OwnerID, &g.AccessHash, &g.Lat, &g.Lng, &g.AccuracyRadius)
	if err != nil {
		return nil, err
	}
	return g, nil
}
