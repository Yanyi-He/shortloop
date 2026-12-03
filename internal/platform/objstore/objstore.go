// Package objstore wraps S3-compatible storage (AWS S3, MinIO, TOS) for uploads and playback.
package objstore

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/Yanyi-He/shortloop/internal/platform/errs"
)

type Config struct {
	Endpoint       string // internal endpoint used by services
	PublicEndpoint string // endpoint browsers reach, used only for presigning
	Region         string
	Bucket         string
	AccessKey      string
	SecretKey      string
}

type Part struct {
	Number int32
	ETag   string
	Bytes  int64
}

type Head struct {
	Bytes int64
	ETag  string
}

// Store is the storage contract; services depend on this interface so tests can fake it.
type Store interface {
	BeginMultipart(ctx context.Context, key, contentType string) (string, error)
	PresignPart(ctx context.Context, key, uploadID string, number int32, ttl time.Duration) (string, error)
	ListParts(ctx context.Context, key, uploadID string) ([]Part, error)
	CompleteMultipart(ctx context.Context, key, uploadID string, parts []Part) error
	AbortMultipart(ctx context.Context, key, uploadID string) error
	Head(ctx context.Context, key string) (*Head, error)
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
}

type S3 struct {
	client *s3.Client
	signer *s3.PresignClient
	bucket string
}

func client(cfg Config, endpoint string) *s3.Client {
	awsCfg := aws.Config{
		Region:                     cfg.Region,
		Credentials:                credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		RetryMaxAttempts:           3,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		HTTPClient:                 &http.Client{Timeout: 15 * time.Second},
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = true
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	})
}

func New(cfg Config) *S3 {
	public := cfg.PublicEndpoint
	if public == "" {
		public = cfg.Endpoint
	}
	return &S3{client: client(cfg, cfg.Endpoint), signer: s3.NewPresignClient(client(cfg, public)), bucket: cfg.Bucket}
}

func Client(cfg Config) *s3.Client { return client(cfg, cfg.Endpoint) }

func unavailable(err error) error {
	if err == nil {
		return nil
	}
	return errs.Unavailable("storage_unavailable", "Media storage is temporarily unavailable.")
}

func (s *S3) BeginMultipart(ctx context.Context, key, contentType string) (string, error) {
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &s.bucket, Key: &key, ContentType: &contentType})
	if err != nil {
		return "", unavailable(err)
	}
	return aws.ToString(out.UploadId), nil
}

func (s *S3) PresignPart(ctx context.Context, key, uploadID string, number int32, ttl time.Duration) (string, error) {
	req, err := s.signer.PresignUploadPart(ctx, &s3.UploadPartInput{Bucket: &s.bucket, Key: &key, UploadId: &uploadID, PartNumber: &number},
		s3.WithPresignExpires(ttl))
	if err != nil {
		return "", unavailable(err)
	}
	return req.URL, nil
}

func (s *S3) ListParts(ctx context.Context, key, uploadID string) ([]Part, error) {
	out, err := s.client.ListParts(ctx, &s3.ListPartsInput{Bucket: &s.bucket, Key: &key, UploadId: &uploadID})
	if err != nil {
		if notFound(err) {
			return nil, nil
		}
		return nil, unavailable(err)
	}
	parts := make([]Part, 0, len(out.Parts))
	for _, p := range out.Parts {
		parts = append(parts, Part{Number: aws.ToInt32(p.PartNumber), ETag: aws.ToString(p.ETag), Bytes: aws.ToInt64(p.Size)})
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].Number < parts[j].Number })
	return parts, nil
}

func (s *S3) CompleteMultipart(ctx context.Context, key, uploadID string, parts []Part) error {
	completed := make([]types.CompletedPart, len(parts))
	for i, p := range parts {
		completed[i] = types.CompletedPart{PartNumber: aws.Int32(p.Number), ETag: aws.String(p.ETag)}
	}
	_, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: &s.bucket, Key: &key, UploadId: &uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed}})
	if err != nil {
		var api smithy.APIError
		if errors.As(err, &api) && (api.ErrorCode() == "InvalidPart" || api.ErrorCode() == "InvalidPartOrder" || api.ErrorCode() == "EntityTooSmall") {
			return errs.Invalid("invalid_parts", "Some uploaded parts are missing or invalid. Resume the upload.")
		}
		return unavailable(err)
	}
	return nil
}

func (s *S3) AbortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: &key, UploadId: &uploadID})
	if err != nil && !notFound(err) {
		return unavailable(err)
	}
	return nil
}

func (s *S3) Head(ctx context.Context, key string) (*Head, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		if notFound(err) {
			return nil, nil
		}
		return nil, unavailable(err)
	}
	return &Head{Bytes: aws.ToInt64(out.ContentLength), ETag: aws.ToString(out.ETag)}, nil
}

func (s *S3) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	req, err := s.signer.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", unavailable(err)
	}
	return req.URL, nil
}

func notFound(err error) bool {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NotFound", "NoSuchKey", "NoSuchUpload", "404":
			return true
		}
	}
	var nf *types.NotFound
	return errors.As(err, &nf)
}

// EnsureBucket creates the bucket if missing (local and CI only; production buckets are
// provisioned with lifecycle rules by infrastructure code).
func (s *S3) EnsureBucket(ctx context.Context) error {
	if _, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.bucket}); err == nil {
		return nil
	}
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	var owned *types.BucketAlreadyOwnedByYou
	if errors.As(err, &owned) {
		return nil
	}
	return err
}
