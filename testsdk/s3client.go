package testsdk

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha3"
	"encoding/base64"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/time/rate"
)

type Client struct {
	S3 *s3.Client
}

func NewGarageClient(
	accessKey string,
	secret string,
) (*Client, error) {
	endpoint := "http://localhost:3901"
	creds := credentials.NewStaticCredentialsProvider(accessKey, secret, "SESSION_TOKEN")
	client := s3.New(s3.Options{
		Region:           "garage",
		BaseEndpoint:     &endpoint,
		Credentials:      creds,
		UsePathStyle:     true,
		RetryMaxAttempts: 1,
		Retryer:          aws.NopRetryer{},
	})
	return &Client{
		S3: client,
	}, nil
}

func NewClient(
	endpoint string,
	accessKey string,
	secretkey string,
) (*Client, error) {
	creds := credentials.NewStaticCredentialsProvider(accessKey, secretkey, "SESSION_TOKEN")
	client := s3.New(s3.Options{
		Region:           "seaweed",
		BaseEndpoint:     &endpoint,
		Credentials:      creds,
		UsePathStyle:     true,
		RetryMaxAttempts: 1,
		Retryer:          aws.NopRetryer{},
	})
	return &Client{
		S3: client,
	}, nil
}

type UploadResult struct {
	Bucket  string
	Key     string
	Sha3Sum []byte
}

func (c *Client) UploadChecksum(ctx context.Context, bucket string, size int) (*UploadResult, error) {
	content := make([]byte, size)
	rand.Read(content)
	checksum := sha3.Sum256(content)
	name := make([]byte, 32)
	rand.Read(name)
	key := fmt.Sprintf("%s/size/%v/%s", bucket, size, base64.URLEncoding.EncodeToString(name))
	_, err := c.S3.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   bytes.NewReader(content),
	})
	if err != nil {
		return nil, fmt.Errorf("put object: %w", err)
	}
	return &UploadResult{
		Bucket:  bucket,
		Key:     key,
		Sha3Sum: checksum[:],
	}, nil
}

// UploadDummy uploads random bytes without checksum
func (c *Client) UploadDummy(ctx context.Context, bucket string, size int) (string, error) {
	content := make([]byte, size)
	rand.Read(content)
	name := make([]byte, 32)
	rand.Read(name)
	key := fmt.Sprintf("%s/dummy/%s", bucket, base64.RawStdEncoding.EncodeToString(name))
	_, err := c.S3.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   bytes.NewReader(content),
	})
	if err != nil {
		return "", fmt.Errorf("put object: %w", err)
	}
	return key, nil
}

type MultipartSettings struct {
	BufferSize     int
	Limiter        *rate.Limiter
	Count          int
	BeforeComplete func()
}

func (c *Client) UploadMultipart(
	ctx context.Context,
	bucket string,
	key string,
	settings MultipartSettings,
) error {
	inp := &s3.CreateMultipartUploadInput{
		Bucket: &bucket,
		Key:    &key,
	}
	upload, err := c.S3.CreateMultipartUpload(ctx, inp)
	if err != nil {
		return fmt.Errorf("create multipart: %w", err)
	}
	parts := make([]types.CompletedPart, settings.Count)
	for i := 0; i < settings.Count; i++ {
		if settings.Limiter != nil {
			err := settings.Limiter.Wait(ctx)
			if err != nil {
				return fmt.Errorf("rate limiter: %w", err)
			}
		}
		num := int32(i + 1)
		buf := make([]byte, settings.BufferSize)
		rand.Read(buf)
		uploadCtx, cancel := context.WithTimeout(ctx, 1 * time.Second)
		out, err := c.S3.UploadPart(uploadCtx, &s3.UploadPartInput{
			Bucket:        &bucket,
			PartNumber:    &num,
			Key:           &key,
			UploadId:      upload.UploadId,
			Body:          bytes.NewReader(buf),
			ContentLength: aws.Int64(int64(settings.BufferSize)),
		})
		cancel()
		if err != nil {
			return fmt.Errorf("upload part: %w", err)
		}
		parts[i] = types.CompletedPart{
			ChecksumCRC32:     out.ChecksumCRC32,
			ChecksumCRC32C:    out.ChecksumCRC32C,
			ChecksumSHA1:      out.ChecksumSHA1,
			ChecksumSHA256:    out.ChecksumSHA256,
			ChecksumCRC64NVME: out.ChecksumCRC64NVME,
			ETag:              out.ETag,
			PartNumber:        &num,
		}
	}
	if settings.BeforeComplete != nil {
		settings.BeforeComplete()
	}
	_, err = c.S3.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   &bucket,
		Key:      &key,
		UploadId: upload.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: parts,
		},
		MpuObjectSize: aws.Int64(int64(settings.BufferSize * settings.Count)),
	})
	if err != nil {
		return fmt.Errorf("complete multipart: %w", err)
	}
	return nil
}

func (c *Client) SetBucketPolicy(ctx context.Context, bucket string, ttlDays int) error {
	ttl := int32(ttlDays)
	_, err := c.S3.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{
		Bucket: &bucket,
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{
			Rules: []types.LifecycleRule{{
				AbortIncompleteMultipartUpload: &types.AbortIncompleteMultipartUpload{
					DaysAfterInitiation: &ttl,
				}, Status: types.ExpirationStatusEnabled,
			}},
		},
	})
	if err != nil {
		return fmt.Errorf("put bucket policy: %w", err)
	}
	conf, err := c.S3.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{
		Bucket: &bucket,
	})
	if err != nil {
		fmt.Println("get bucket policy:", err)
		return nil
	}
	for _, x := range conf.Rules {
		fmt.Println("Rule ID:", x.ID)
		fmt.Println("expiration:", x.Expiration)
		if x.AbortIncompleteMultipartUpload != nil && x.AbortIncompleteMultipartUpload.DaysAfterInitiation != nil {
			fmt.Println("incomplete multipart ttl:", *x.AbortIncompleteMultipartUpload.DaysAfterInitiation)
		}
		fmt.Println("status:", x.Status)
	}
	return nil
}

func (c *Client) ObjectHash(ctx context.Context, bucket string, key string) ([]byte, error) {
	inp := s3.GetObjectInput{
		Bucket: &bucket,
		Key:    &key,
	}
	out, err := c.S3.GetObject(ctx, &inp)
	if err != nil {
		return nil, fmt.Errorf("get object: %w", err)
	}
	hash := sha3.New256()
	_, err = io.Copy(hash, out.Body)
	out.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("read s3 response: %w", err)
	}
	return hash.Sum(nil), nil
}
