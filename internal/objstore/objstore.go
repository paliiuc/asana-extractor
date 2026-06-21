package objstore

import (
	"bytes"
	"context"
	"path"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Key constructs an object key for storing an entity in S3/MinIO.
func Key(prefix, runID, subdir, gid string) string {
	return path.Join(prefix, runID, subdir, gid+".json")
}

// Config holds MinIO/S3 connection and bucket configuration.
type Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool
}

// Sink is a MinIO/S3 storage sink for JSON objects.
type Sink struct {
	client *minio.Client
	bucket string
}

// New creates a new MinIO sink, initializing the client and ensuring the bucket exists.
func New(ctx context.Context, cfg Config) (*Sink, error) {
	cl, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, err
	}

	exists, err := cl.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, err
	}

	if !exists {
		if err := cl.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
			return nil, err
		}
	}

	return &Sink{client: cl, bucket: cfg.Bucket}, nil
}

// Put uploads data to the MinIO bucket at the given key.
func (s *Sink) Put(ctx context.Context, key string, data []byte) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: "application/json"})
	return err
}
