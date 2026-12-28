package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	metadataSuffix = ".metadata"
	// real metadata is a few hundred bytes
	maxMetadataSize = 64 * 1024
	// the SDK has no read timeout, one request that is never answered would block every later run
	maxPurgeTime = 24 * time.Hour
)

var uploadKey = regexp.MustCompile(`^[0-9A-Za-z]+/[^/]+$`)

// s3Purge is a single purge run
type s3Purge struct {
	*S3Storage
	expiry time.Time

	// lastKey and files describe the position in the listing, see visit
	lastKey string
	files   []s3PurgeFile

	unsorted bool
	purged   int
	failed   int
	lastErr  error
}

type s3PurgeFile struct {
	key     string
	expired bool
}

// Purge deletes the uploads that are older than days.
//
// The bucket may hold objects of other applications. Only a <token>/<file> whose <file>.metadata was
// written by transfer.sh is deleted, together with that metadata. The age is the age of the file, as the
// metadata is written again when downloads are counted.
//
// The file goes first: metadata that is left behind can still be recognized by a later run, a file
// without metadata can't.
func (s *S3Storage) Purge(ctx context.Context, days time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, maxPurgeTime)
	defer cancel()

	p := &s3Purge{S3Storage: s, expiry: time.Now().Add(-days)}

	err := p.run(ctx)
	if p.unsorted {
		err = errors.Join(err, errors.New("the bucket listing is not sorted by key, expired uploads may have been missed"))
	}
	if p.failed > 0 {
		err = errors.Join(err, fmt.Errorf("%d expired uploads could not be purged, last error: %w", p.failed, p.lastErr))
	}
	if p.purged > 0 {
		s.logger.Printf("Purged %d expired uploads from S3 Bucket", p.purged)
	}

	return err
}

func (p *s3Purge) run(ctx context.Context) error {
	request := &s3.ListObjectsV2Input{
		Bucket: aws.String(p.bucket),
		// file names may hold characters that are not valid in XML
		EncodingType: types.EncodingTypeUrl,
	}

	for {
		page, err := p.s3.ListObjectsV2(ctx, request)
		if err != nil {
			return fmt.Errorf("list bucket: %w", err)
		}

		for _, object := range page.Contents {
			key := aws.ToString(object.Key)
			if page.EncodingType == types.EncodingTypeUrl {
				if key, err = url.QueryUnescape(key); err != nil {
					return fmt.Errorf("list bucket: %w", err)
				}
			}

			expired := object.LastModified != nil && object.LastModified.Before(p.expiry)
			if err := p.visit(ctx, key, expired, aws.ToInt64(object.Size)); err != nil {
				return err
			}
		}

		if !aws.ToBool(page.IsTruncated) {
			return nil
		}

		next := aws.ToString(page.NextContinuationToken)
		if next == "" || next == aws.ToString(request.ContinuationToken) {
			return errors.New("list bucket: the listing is truncated but can't be continued")
		}
		request.ContinuationToken = aws.String(next)
	}
}

// visit handles the next key of the listing.
//
// Keys are listed in order, so <file> comes before <file>.metadata and every key in between starts with
// <file>. It is enough to remember the files that are a prefix of the current key.
func (p *s3Purge) visit(ctx context.Context, key string, expired bool, size int64) error {
	p.unsorted = p.unsorted || key < p.lastKey
	p.lastKey = key

	for len(p.files) > 0 && !strings.HasPrefix(key, p.files[len(p.files)-1].key) {
		p.files = p.files[:len(p.files)-1]
	}

	if !uploadKey.MatchString(key) {
		return nil
	}

	var err error
	if file, ok := strings.CutSuffix(key, metadataSuffix); ok && size <= maxMetadataSize {
		i := slices.IndexFunc(p.files, func(f s3PurgeFile) bool { return f.key == file })
		if i >= 0 && p.files[i].expired {
			err = p.count(ctx, p.purgeUpload(ctx, file))
		} else if i < 0 && expired && uploadKey.MatchString(file) {
			err = p.count(ctx, p.purgeLeftover(ctx, file))
		}
	}

	p.files = append(p.files, s3PurgeFile{key: key, expired: expired})

	return err
}

func (p *s3Purge) purgeUpload(ctx context.Context, file string) error {
	if own, err := p.hasOwnMetadata(ctx, file); err != nil || !own {
		return err
	}
	if err := p.deleteUpload(ctx, file); err != nil {
		return err
	}

	p.purged++

	return nil
}

// purgeLeftover deletes the metadata of a failed upload or an interrupted purge
func (p *s3Purge) purgeLeftover(ctx context.Context, file string) error {
	if own, err := p.hasOwnMetadata(ctx, file); err != nil || !own {
		return err
	}

	// the upload may have finished after the bucket was listed
	_, err := p.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(file)})
	if err == nil {
		return nil
	} else if !isMissingObject(err) {
		return err
	}

	return p.deleteObject(ctx, file+metadataSuffix)
}

// count records a failure, so that one refused delete doesn't stop the others. It returns an error only if
// the run was canceled.
func (p *s3Purge) count(ctx context.Context, err error) error {
	if err != nil && ctx.Err() == nil {
		p.failed++
		p.lastErr = err
	}

	return ctx.Err()
}

// hasOwnMetadata tells if the metadata of a file was written by transfer.sh
func (s *S3Storage) hasOwnMetadata(ctx context.Context, file string) (bool, error) {
	response, err := s.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(file + metadataSuffix),
	})
	if isMissingObject(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	defer CloseCheck(response.Body)

	content, err := io.ReadAll(io.LimitReader(response.Body, maxMetadataSize))
	if err != nil {
		return false, err
	}

	// these fields exist since the first version that wrote metadata
	var metadata struct {
		ContentType  *string
		Downloads    *int
		MaxDownloads *int
		MaxDate      *time.Time
	}
	if json.Unmarshal(content, &metadata) != nil {
		return false, nil
	}

	return metadata.ContentType != nil && metadata.Downloads != nil && metadata.MaxDownloads != nil && metadata.MaxDate != nil, nil
}

// deleteUpload deletes a file before its metadata, see Purge
func (s *S3Storage) deleteUpload(ctx context.Context, file string) error {
	if err := s.deleteObject(ctx, file); err != nil {
		return err
	}

	return s.deleteObject(ctx, file+metadataSuffix)
}

func (s *S3Storage) deleteObject(ctx context.Context, key string) error {
	_, err := s.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	// AWS reports success for a missing object, some other servers don't
	if isMissingObject(err) {
		return nil
	}

	return err
}

func isMissingObject(err error) bool {
	var apiErr interface{ ErrorCode() string }
	if !errors.As(err, &apiErr) {
		return false
	}

	return apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound"
}
