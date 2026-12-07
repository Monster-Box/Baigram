package media

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type S3Config struct {
	Endpoint    string
	AccessKey   string
	SecretKey   string
	Bucket      string
	Region      string
	UseSSL      bool
	FallbackDir string
}

type S3 struct {
	client   *minio.Client
	bucket   string
	fallback *Local
}

func NewS3(cfg S3Config) (*S3, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, errors.New("media: s3 endpoint and bucket are required")
	}
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("media: s3 client: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	exists, err := client.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("media: s3 bucket check: %w", err)
	}
	if !exists {
		if err := client.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: cfg.Region}); err != nil {
			return nil, fmt.Errorf("media: s3 create bucket: %w", err)
		}
	}
	s := &S3{client: client, bucket: cfg.Bucket}
	if cfg.FallbackDir != "" {
		if fb, err := NewLocal(cfg.FallbackDir); err == nil {
			s.fallback = fb
		}
	}
	return s, nil
}

func (s *S3) objectName(key string) string { return escapeKey(key) }

func (s *S3) Read(key string, offset int64, limit int) ([]byte, bool) {
	if offset < 0 || limit <= 0 {
		return []byte{}, true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := s.objectName(key)
	info, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{})
	if err == nil {
		if offset >= info.Size {
			return []byte{}, true
		}
		end := offset + int64(limit) - 1
		if end >= info.Size {
			end = info.Size - 1
		}
		opts := minio.GetObjectOptions{}
		if err := opts.SetRange(offset, end); err == nil {
			obj, err := s.client.GetObject(ctx, s.bucket, name, opts)
			if err == nil {
				data, readErr := io.ReadAll(io.LimitReader(obj, int64(limit)))
				_ = obj.Close()
				if readErr == nil {
					return data, true
				}
			}
		}
	}
	if s.fallback != nil {
		return s.fallback.Read(key, offset, limit)
	}
	return nil, false
}

func (s *S3) Size(key string) (int64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	info, err := s.client.StatObject(ctx, s.bucket, s.objectName(key), minio.StatObjectOptions{})
	if err == nil {
		return info.Size, true
	}
	if s.fallback != nil {
		return s.fallback.Size(key)
	}
	return 0, false
}

func (s *S3) Write(key string, data []byte) error {
	return s.WriteReader(key, bytes.NewReader(data), int64(len(data)))
}

func (s *S3) WriteReader(key string, r io.Reader, size int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err := s.client.PutObject(ctx, s.bucket, s.objectName(key), r, size,
		minio.PutObjectOptions{ContentType: "application/octet-stream"})
	if err != nil {
		return fmt.Errorf("media: s3 put: %w", err)
	}
	return nil
}

func (s *S3) Delete(key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := s.client.RemoveObject(ctx, s.bucket, s.objectName(key), minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("media: s3 delete: %w", err)
	}
	if s.fallback != nil {
		_ = s.fallback.Delete(key)
	}
	return nil
}
