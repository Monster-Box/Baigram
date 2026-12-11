package database

import (
	"context"
)

type FileBlob struct {
	LocationKey string
	Backend     string
	ObjectKey   string
	Size        int64
	SHA256      []byte
	MimeType    string
}

func (s *Store) PutFileBlob(ctx context.Context, blob FileBlob) error {
	_, err := s.DB.ExecContext(ctx,
		`INSERT INTO file_blobs (location_key, backend, object_key, size, sha256, mime_type)
		 VALUES (?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE backend=VALUES(backend), object_key=VALUES(object_key),
		   size=VALUES(size), sha256=VALUES(sha256), mime_type=VALUES(mime_type)`,
		blob.LocationKey, blob.Backend, blob.ObjectKey, blob.Size, blob.SHA256, blob.MimeType)
	return err
}

func (s *Store) GetFileBlob(ctx context.Context, locationKey string) (*FileBlob, error) {
	var blob FileBlob
	err := s.DB.QueryRowContext(ctx,
		`SELECT location_key, backend, object_key, size, sha256, mime_type
		 FROM file_blobs WHERE location_key=?`, locationKey,
	).Scan(&blob.LocationKey, &blob.Backend, &blob.ObjectKey, &blob.Size, &blob.SHA256, &blob.MimeType)
	if err != nil {
		return nil, err
	}
	return &blob, nil
}

func (s *Store) DeleteFileBlob(ctx context.Context, locationKey string) error {
	_, err := s.DB.ExecContext(ctx, `DELETE FROM file_blobs WHERE location_key=?`, locationKey)
	return err
}
