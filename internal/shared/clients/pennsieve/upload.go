package pennsieve

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/sync/errgroup"
)

const (
	partSize        = 64 * 1024 * 1024 // 64 MB per part
	fileConcurrency = 16               // files uploading at once
	renewWindow     = 5 * time.Minute  // renew this long before credentials expire
)

// RenewFunc fetches fresh upload credentials for the asset being uploaded.
type RenewFunc func(ctx context.Context) (*UploadCredentials, error)

// UploadFiles uploads all files to S3 using temporary credentials scoped
// to the asset prefix. Each file is uploaded with its path relative to
// uploadRoot appended to creds.KeyPrefix, so uploadRoot becomes the asset
// prefix itself.
//
// The credentials last at most an hour, so renew is called whenever they
// are within renewWindow of expiring.
func UploadFiles(ctx context.Context, creds *UploadCredentials, renew RenewFunc, files []string, uploadRoot string) error {
	region := creds.Region
	if region == "" {
		region = "us-east-1"
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(newRenewingCredentials(creds, renew)),
	)
	if err != nil {
		return fmt.Errorf("creating S3 config: %w", err)
	}

	start := time.Now()
	if err := uploadFiles(ctx, s3.NewFromConfig(cfg), creds.Bucket, creds.KeyPrefix, files, uploadRoot); err != nil {
		return err
	}
	slog.Info("S3 upload finished", "fileCount", len(files), "elapsed", time.Since(start).Round(time.Second).String())
	return nil
}

// uploadFiles uploads up to fileConcurrency files at once. Asset bundles are
// mostly many small files, so one at a time is bound by request latency.
func uploadFiles(ctx context.Context, client manager.UploadAPIClient, bucket, keyPrefix string, files []string, uploadRoot string) error {
	uploader := manager.NewUploader(client, func(u *manager.Uploader) {
		u.PartSize = partSize
	})

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(fileConcurrency)
	for i, localPath := range files {
		g.Go(func() error {
			rel, _ := filepath.Rel(uploadRoot, localPath)
			s3Key := keyPrefix + rel
			slog.Info("uploading file", "index", i+1, "total", len(files), "file", rel, "bucket", bucket, "key", s3Key)

			file, err := os.Open(localPath)
			if err != nil {
				return fmt.Errorf("opening %s: %w", localPath, err)
			}
			defer file.Close()

			_, err = uploader.Upload(ctx, &s3.PutObjectInput{
				Bucket:            aws.String(bucket),
				Key:               aws.String(s3Key),
				Body:              file,
				ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
			})
			if err != nil {
				return fmt.Errorf("uploading %s: %w", rel, err)
			}
			return nil
		})
	}
	return g.Wait()
}

// newRenewingCredentials wraps the credentials from asset creation in the
// SDK's cache, which calls Retrieve again renewWindow before they expire.
func newRenewingCredentials(initial *UploadCredentials, renew RenewFunc) *aws.CredentialsCache {
	p := &renewingProvider{
		next:      initial,
		renew:     renew,
		bucket:    initial.Bucket,
		keyPrefix: initial.KeyPrefix,
	}
	return aws.NewCredentialsCache(p, func(o *aws.CredentialsCacheOptions) {
		o.ExpiryWindow = renewWindow
	})
}

// renewingProvider hands out the credentials from asset creation first, then
// renews. The SDK cache calls Retrieve one caller at a time, so no lock.
type renewingProvider struct {
	next      *UploadCredentials
	renew     RenewFunc
	bucket    string
	keyPrefix string
}

func (p *renewingProvider) Retrieve(ctx context.Context) (aws.Credentials, error) {
	creds := p.next
	p.next = nil

	if creds == nil {
		fresh, err := p.renew(ctx)
		if err != nil {
			return aws.Credentials{}, err
		}
		// Credentials for another prefix would scatter the asset's files.
		if fresh.Bucket != p.bucket || fresh.KeyPrefix != p.keyPrefix {
			return aws.Credentials{}, fmt.Errorf("renewed credentials are for s3://%s/%s, want s3://%s/%s",
				fresh.Bucket, fresh.KeyPrefix, p.bucket, p.keyPrefix)
		}
		creds = fresh
	}

	expires, err := time.Parse(time.RFC3339, creds.Expiration)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("parsing credential expiration %q: %w", creds.Expiration, err)
	}
	slog.Info("upload credentials loaded", "expiresAt", expires.Format(time.RFC3339))

	return aws.Credentials{
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		SessionToken:    creds.SessionToken,
		CanExpire:       true,
		Expires:         expires,
	}, nil
}
