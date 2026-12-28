package objstore

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

type s3Store struct {
	client          *s3.Client
	ownedTransports []*http.Transport
	bucket          string
	prefix          string
}

func openS3(ctx context.Context, dest s3Dest, opts Options) (*s3Store, error) {
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	fsys := opts.FS
	if fsys == nil {
		fsys = vfs.OS{}
	}
	endpoint, err := resolveS3Endpoint(lookup)
	if err != nil {
		return nil, err
	}
	usePathStyle, err := resolveS3PathStyle(lookup, endpoint)
	if err != nil {
		return nil, err
	}
	reqChecksum, err := resolveRequestChecksum(lookup)
	if err != nil {
		return nil, err
	}
	respChecksum, err := resolveResponseChecksum(lookup)
	if err != nil {
		return nil, err
	}
	clients, err := newS3Clients(opts, lookup)
	if err != nil {
		return nil, err
	}
	region, creds, err := resolveS3Credentials(ctx, fsys, clients, opts.IsolateEnv, lookup)
	if err != nil {
		return nil, err
	}

	cfg := aws.Config{
		Region:                     region,
		Credentials:                creds,
		HTTPClient:                 clients.s3Client,
		RequestChecksumCalculation: reqChecksum,
		ResponseChecksumValidation: respChecksum,
	}

	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = usePathStyle
		o.RequestChecksumCalculation = reqChecksum
		o.ResponseChecksumValidation = respChecksum
		if endpoint != "" {
			o.BaseEndpoint = new(endpoint)
		} else {
			o.BaseEndpoint = nil
		}
	})
	return &s3Store{
		client:          client,
		ownedTransports: clients.ownedTransports,
		bucket:          dest.bucket,
		prefix:          dest.prefix,
	}, nil
}

func (s *s3Store) fullKey(key backupfmt.ObjectKey) string {
	return s.prefix + key.String()
}

func (s *s3Store) stripPrefix(full string) (backupfmt.ObjectKey, bool) {
	rel, ok := strings.CutPrefix(full, s.prefix)
	if !ok {
		return backupfmt.ObjectKey{}, false
	}
	k, err := backupfmt.ParseObjectKey(rel)
	if err != nil {
		return backupfmt.ObjectKey{}, false
	}
	return k, true
}

func (s *s3Store) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.putExclusive(ctx, key, data)
}

func (s *s3Store) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.putExclusive(ctx, key, data, func(o *s3.Options) { o.Retryer = aws.NopRetryer{} })
}

func (s *s3Store) putExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte, optFns ...func(*s3.Options)) error {
	if err := validateKey(OpPutExclusive, key); err != nil {
		return err
	}
	if err := validateSinglePutSize(OpPutExclusive, key, int64(len(data))); err != nil {
		return err
	}
	if err := checkNetworkFault(OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        new(s.bucket),
		Key:           new(s.fullKey(key)),
		Body:          bytes.NewReader(data),
		ContentLength: new(int64(len(data))),
		IfNoneMatch:   new("*"),
	}, optFns...)
	if err != nil {
		return classifyPutExclusiveError(opt.Some(key), err)
	}
	return nil
}

func (s *s3Store) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := validateKey(OpPut, key); err != nil {
		return err
	}
	if err := validateSinglePutSize(OpPut, key, int64(len(data))); err != nil {
		return err
	}
	if err := checkNetworkFault(OpPut, opt.Some(key)); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        new(s.bucket),
		Key:           new(s.fullKey(key)),
		Body:          bytes.NewReader(data),
		ContentLength: new(int64(len(data))),
	})
	if err != nil {
		return classifyS3Error(OpPut, opt.Some(key), err, false)
	}
	return nil
}

func (s *s3Store) Get(ctx context.Context, key backupfmt.ObjectKey) (data []byte, err error) {
	if err := validateKey(OpGet, key); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpGet, opt.Some(key)); err != nil {
		return nil, err
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: new(s.bucket),
		Key:    new(s.fullKey(key)),
	})
	if err != nil {
		return nil, classifyS3Error(OpGet, opt.Some(key), err, false)
	}
	defer func() {
		if cerr := out.Body.Close(); cerr != nil {
			err = errors.Join(err, classifyBodyError(OpGet, opt.Some(key), cerr))
		}
	}()
	data, err = io.ReadAll(out.Body)
	if err != nil {
		return nil, classifyBodyError(OpGet, opt.Some(key), err)
	}
	return data, nil
}

func (s *s3Store) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) (data []byte, err error) {
	if err := validateKey(OpGetRange, key); err != nil {
		return nil, err
	}
	if err := validateRange(key, offset, n); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpGetRange, opt.Some(key)); err != nil {
		return nil, err
	}
	if n == 0 {
		_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: new(s.bucket),
			Key:    new(s.fullKey(key)),
		})
		if err != nil {
			return nil, classifyS3Error(OpGetRange, opt.Some(key), err, true)
		}
		return []byte{}, nil
	}
	rng := fmt.Sprintf("bytes=%d-%d", offset, offset+n-1)
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: new(s.bucket),
		Key:    new(s.fullKey(key)),
		Range:  new(rng),
	})
	if err != nil {
		if status, ok := httpStatusCode(err); ok && status == http.StatusRequestedRangeNotSatisfiable {
			return []byte{}, nil
		}
		return nil, classifyS3Error(OpGetRange, opt.Some(key), err, false)
	}
	defer func() {
		if cerr := out.Body.Close(); cerr != nil {
			err = errors.Join(err, classifyBodyError(OpGetRange, opt.Some(key), cerr))
		}
	}()
	data, err = io.ReadAll(out.Body)
	if err != nil {
		return nil, classifyBodyError(OpGetRange, opt.Some(key), err)
	}
	return data, nil
}

func (s *s3Store) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	var cursor opt.Val[PageCursor]
	for {
		page, err := s.ListPage(ctx, prefix, cursor, MaxListPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Objects...)
		if !page.NextCursor.IsSome() {
			break
		}
		cursor = page.NextCursor
	}
	slices.SortFunc(out, func(a, b ObjectInfo) int {
		return cmp.Compare(a.Key.String(), b.Key.String())
	})
	return out, nil
}

func (s *s3Store) ListPage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListPageResult, error) {
	if err := validatePrefix(OpList, prefix); err != nil {
		return ListPageResult{}, err
	}
	cur, hasCursor, err := unwrapCursor(OpList, cursor)
	if err != nil {
		return ListPageResult{}, err
	}
	limit, err := normalizePageSize(OpList, maxKeys)
	if err != nil {
		return ListPageResult{}, err
	}
	if err := checkNetworkFault(OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return ListPageResult{}, err
	}
	fullPrefix := s.prefix + prefix
	in := &s3.ListObjectsV2Input{
		Bucket:  new(s.bucket),
		MaxKeys: new(int32(limit)),
	}
	if name, ok := cur.skipped(); ok {
		in.StartAfter = new(s.prefix + name)
	} else if hasCursor {
		in.ContinuationToken = new(string(cur))
	}
	if fullPrefix != "" {
		in.Prefix = new(fullPrefix)
	}
	resp, err := s.client.ListObjectsV2(ctx, in)
	if err != nil {
		return ListPageResult{}, classifyS3Error(OpList, opt.None[backupfmt.ObjectKey](), err, false)
	}
	out := make([]ObjectInfo, 0, len(resp.Contents))
	for _, obj := range resp.Contents {
		if obj.Key == nil {
			return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
		}
		k, ok := s.stripPrefix(*obj.Key)
		if !ok {
			return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
		}
		var sz int64
		if obj.Size != nil {
			sz = *obj.Size
		}
		out = append(out, ObjectInfo{Key: k, Size: sz})
	}
	var nextCursor opt.Val[PageCursor]
	if resp.IsTruncated != nil && *resp.IsTruncated {
		if resp.NextContinuationToken == nil || *resp.NextContinuationToken == "" {
			return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		if hasCursor && *resp.NextContinuationToken == string(cur) {
			return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		nextCursor = opt.Some(PageCursor(*resp.NextContinuationToken))
	}
	slices.SortFunc(out, func(a, b ObjectInfo) int {
		return cmp.Compare(a.Key.String(), b.Key.String())
	})
	return ListPageResult{Objects: out, NextCursor: nextCursor}, nil
}

func (s *s3Store) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	if err := validateKey(OpDelete, key); err != nil {
		return err
	}
	if err := checkNetworkFault(OpDelete, opt.Some(key)); err != nil {
		return err
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: new(s.bucket),
		Key:    new(s.fullKey(key)),
	})
	if err != nil {
		se := classifyS3Error(OpDelete, opt.Some(key), err, false)
		if errors.Is(se, ErrNotFound) {
			return nil
		}
		return se
	}
	return nil
}

func (s *s3Store) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (MultipartUpload, error) {
	if err := validateKey(OpStartMultipart, key); err != nil {
		return MultipartUpload{}, err
	}
	partSize, err := MultipartPartSize(totalSize)
	if err != nil {
		return MultipartUpload{}, storeErr(OpStartMultipart, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	if err := checkNetworkFault(OpStartMultipart, opt.Some(key)); err != nil {
		return MultipartUpload{}, err
	}
	resp, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: new(s.bucket),
		Key:    new(s.fullKey(key)),
	})
	if err != nil {
		return MultipartUpload{}, classifyS3Error(OpStartMultipart, opt.Some(key), err, false)
	}
	if resp.UploadId == nil || *resp.UploadId == "" {
		return MultipartUpload{}, storeErr(OpStartMultipart, opt.Some(key), opt.None[int](), errIOFailure)
	}
	return MultipartUpload{
		Key:      key,
		UploadID: UploadID(*resp.UploadId),
		PartSize: partSize,
	}, nil
}

func (s *s3Store) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int32, data []byte) (CompletedPart, error) {
	if err := validateKey(OpUploadPart, upload.Key); err != nil {
		return CompletedPart{}, err
	}
	if err := validatePartNumber(OpUploadPart, upload.Key, partNumber); err != nil {
		return CompletedPart{}, err
	}
	if upload.UploadID == "" {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	if err := validatePartSize(OpUploadPart, upload, int64(len(data))); err != nil {
		return CompletedPart{}, err
	}
	if err := checkNetworkFault(OpUploadPart, opt.Some(upload.Key)); err != nil {
		return CompletedPart{}, err
	}
	resp, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        new(s.bucket),
		Key:           new(s.fullKey(upload.Key)),
		UploadId:      new(string(upload.UploadID)),
		PartNumber:    new(partNumber),
		Body:          bytes.NewReader(data),
		ContentLength: new(int64(len(data))),
	})
	if err != nil {
		return CompletedPart{}, classifyS3Error(OpUploadPart, opt.Some(upload.Key), err, false)
	}
	if resp.ETag == nil || *resp.ETag == "" {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), errIOFailure)
	}
	return CompletedPart{PartNumber: partNumber, ETag: PartETag(*resp.ETag)}, nil
}

func (s *s3Store) ListUploadedParts(ctx context.Context, upload MultipartUpload) ([]CompletedPart, error) {
	if err := validateKey(OpListParts, upload.Key); err != nil {
		return nil, err
	}
	if upload.UploadID == "" {
		return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	if err := checkNetworkFault(OpListParts, opt.Some(upload.Key)); err != nil {
		return nil, err
	}
	var marker *string
	var prevMarker int32
	var out []CompletedPart
	for {
		resp, err := s.client.ListParts(ctx, &s3.ListPartsInput{
			Bucket:           new(s.bucket),
			Key:              new(s.fullKey(upload.Key)),
			UploadId:         new(string(upload.UploadID)),
			PartNumberMarker: marker,
		})
		if err != nil {
			return nil, classifyS3Error(OpListParts, opt.Some(upload.Key), err, false)
		}
		for _, p := range resp.Parts {
			if p.PartNumber == nil || p.ETag == nil {
				return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), errIOFailure)
			}
			out = append(out, CompletedPart{PartNumber: *p.PartNumber, ETag: PartETag(*p.ETag)})
		}
		if resp.IsTruncated == nil || !*resp.IsTruncated {
			break
		}
		if resp.NextPartNumberMarker == nil || *resp.NextPartNumberMarker == "" {
			return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), errIOFailure)
		}
		nextNum, nerr := strconv.ParseInt(*resp.NextPartNumberMarker, 10, 32)
		if nerr != nil || nextNum < 1 || nextNum > MaxMultipartParts || int32(nextNum) <= prevMarker {
			return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), errIOFailure)
		}
		prevMarker = int32(nextNum)
		marker = resp.NextPartNumberMarker
	}
	slices.SortFunc(out, func(a, b CompletedPart) int {
		return cmp.Compare(a.PartNumber, b.PartNumber)
	})
	return out, nil
}

func (s *s3Store) CompleteMultipart(ctx context.Context, upload MultipartUpload, parts []CompletedPart) error {
	if err := validateKey(OpCompleteUpload, upload.Key); err != nil {
		return err
	}
	if upload.UploadID == "" {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	sorted, err := sortAndValidateParts(upload.Key, parts)
	if err != nil {
		return err
	}
	if err := checkNetworkFault(OpCompleteUpload, opt.Some(upload.Key)); err != nil {
		return err
	}
	completed := make([]types.CompletedPart, len(sorted))
	for i, p := range sorted {
		completed[i] = types.CompletedPart{
			PartNumber: new(p.PartNumber),
			ETag:       new(string(p.ETag)),
		}
	}
	_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          new(s.bucket),
		Key:             new(s.fullKey(upload.Key)),
		UploadId:        new(string(upload.UploadID)),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		return classifyS3Error(OpCompleteUpload, opt.Some(upload.Key), err, false)
	}
	return nil
}

func (s *s3Store) ListIncomplete(ctx context.Context, prefix string) ([]IncompleteUpload, error) {
	var out []IncompleteUpload
	var cursor opt.Val[PageCursor]
	for {
		page, err := s.ListIncompletePage(ctx, prefix, cursor, MaxListPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Uploads...)
		if !page.NextCursor.IsSome() {
			break
		}
		cursor = page.NextCursor
	}
	slices.SortFunc(out, func(a, b IncompleteUpload) int {
		if c := cmp.Compare(a.Key.String(), b.Key.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	return out, nil
}

func (s *s3Store) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListIncompletePageResult, error) {
	if err := validatePrefix(OpListIncomplete, prefix); err != nil {
		return ListIncompletePageResult{}, err
	}
	cur, hasCursor, err := unwrapCursor(OpListIncomplete, cursor)
	if err != nil {
		return ListIncompletePageResult{}, err
	}
	limit, err := normalizePageSize(OpListIncomplete, maxKeys)
	if err != nil {
		return ListIncompletePageResult{}, err
	}
	if err := checkNetworkFault(OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return ListIncompletePageResult{}, err
	}
	fullPrefix := s.prefix + prefix
	in := &s3.ListMultipartUploadsInput{
		Bucket:     new(s.bucket),
		MaxUploads: new(int32(limit)),
	}
	var prevKey, prevID string
	if hasCursor {
		prevKey, prevID = decodeIncompleteCursor(cur)
		if prevKey != "" {
			in.KeyMarker = new(prevKey)
		}
		if prevID != "" {
			in.UploadIdMarker = new(prevID)
		}
	}
	if fullPrefix != "" {
		in.Prefix = new(fullPrefix)
	}
	resp, err := s.client.ListMultipartUploads(ctx, in)
	if err != nil {
		return ListIncompletePageResult{}, classifyS3Error(OpListIncomplete, opt.None[backupfmt.ObjectKey](), err, false)
	}
	out := make([]IncompleteUpload, 0, len(resp.Uploads))
	for _, up := range resp.Uploads {
		if up.Key == nil || up.UploadId == nil {
			return ListIncompletePageResult{}, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
		}
		k, ok := s.stripPrefix(*up.Key)
		if !ok {
			// Skip incomplete uploads outside the backup key namespace while
			// still advancing S3's own pagination markers below.
			continue
		}
		out = append(out, IncompleteUpload{Key: k, UploadID: UploadID(*up.UploadId)})
	}
	var nextCursor opt.Val[PageCursor]
	if resp.IsTruncated != nil && *resp.IsTruncated {
		if resp.NextKeyMarker == nil || *resp.NextKeyMarker == "" {
			return ListIncompletePageResult{}, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		nextKey := *resp.NextKeyMarker
		nextID := ""
		if resp.NextUploadIdMarker != nil {
			nextID = *resp.NextUploadIdMarker
		}
		if hasCursor && (nextKey < prevKey || (nextKey == prevKey && nextID <= prevID)) {
			return ListIncompletePageResult{}, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		nextCursor = opt.Some(encodeIncompleteCursor(nextKey, nextID))
	}
	slices.SortFunc(out, func(a, b IncompleteUpload) int {
		if c := cmp.Compare(a.Key.String(), b.Key.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	return ListIncompletePageResult{Uploads: out, NextCursor: nextCursor}, nil
}

func (s *s3Store) AbortIncomplete(ctx context.Context, upload IncompleteUpload) error {
	if err := validateKey(OpAbortIncomplete, upload.Key); err != nil {
		return err
	}
	if upload.UploadID == "" {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	if err := checkNetworkFault(OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   new(s.bucket),
		Key:      new(s.fullKey(upload.Key)),
		UploadId: new(string(upload.UploadID)),
	})
	if err != nil {
		se := classifyS3Error(OpAbortIncomplete, opt.Some(upload.Key), err, false)
		if errors.Is(se, ErrNotFound) {
			return nil
		}
		return se
	}
	return nil
}

func (s *s3Store) Close() error {
	for _, tr := range s.ownedTransports {
		tr.CloseIdleConnections()
	}
	return nil
}

func classifyContextError(op Op, key opt.Val[backupfmt.ObjectKey], err error) (error, bool) {
	if errors.Is(err, context.Canceled) {
		return storeErr(op, key, opt.None[int](), context.Canceled), true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return storeErr(op, key, opt.None[int](), context.DeadlineExceeded), true
	}
	return nil, false
}

func classifyBodyError(op Op, key opt.Val[backupfmt.ObjectKey], err error) error {
	if ce, ok := classifyContextError(op, key, err); ok {
		return ce
	}
	return storeErr(op, key, opt.None[int](), ErrUnreachable)
}

func isTransportError(err error) bool {
	if _, ok := errors.AsType[*smithyhttp.RequestSendError](err); ok {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return false
}

func classifyAPIErrorCode(err error) string {
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		return apiErr.ErrorCode()
	}
	return ""
}

func classifyPutExclusiveError(key opt.Val[backupfmt.ObjectKey], err error) error {
	if ce, ok := classifyContextError(OpPutExclusive, key, err); ok {
		return ce
	}
	if status, hasStatus := httpStatusCode(err); hasStatus {
		switch status {
		case http.StatusPreconditionFailed:
			return storeErr(OpPutExclusive, key, opt.Some(status), ErrAlreadyExists)
		case http.StatusConflict:
			return storeErr(OpPutExclusive, key, opt.Some(status), ErrConflict)
		case http.StatusNotImplemented, http.StatusMethodNotAllowed:
			return storeErr(OpPutExclusive, key, opt.Some(status), ErrConditionalCreateUnsupported)
		case http.StatusBadRequest:
			if isConditionalHeaderError(err) {
				return storeErr(OpPutExclusive, key, opt.Some(status), ErrConditionalCreateUnsupported)
			}
		case http.StatusNotFound:
			if classifyAPIErrorCode(err) == "NoSuchBucket" {
				return storeErr(OpPutExclusive, key, opt.Some(status), ErrBucketNotFound)
			}
		default:
			if status >= http.StatusInternalServerError {
				return storeErr(OpPutExclusive, key, opt.Some(status), ErrUnreachable)
			}
		}
		return storeErr(OpPutExclusive, key, opt.Some(status), errHTTPStatus)
	}
	if classifyAPIErrorCode(err) == "NoSuchBucket" {
		return storeErr(OpPutExclusive, key, opt.Some(http.StatusNotFound), ErrBucketNotFound)
	}
	if isTransportError(err) {
		return storeErr(OpPutExclusive, key, opt.None[int](), ErrUnreachable)
	}
	return storeErr(OpPutExclusive, key, opt.None[int](), errRequestFailed)
}

func classifyS3Error(op Op, key opt.Val[backupfmt.ObjectKey], err error, allowBodylessNotFound bool) error {
	if ce, ok := classifyContextError(op, key, err); ok {
		return ce
	}
	code := classifyAPIErrorCode(err)
	if status, hasStatus := httpStatusCode(err); hasStatus {
		if status == http.StatusNotFound {
			switch code {
			case "NoSuchBucket":
				return storeErr(op, key, opt.Some(status), ErrBucketNotFound)
			case "NoSuchKey", "NoSuchUpload":
				return storeErr(op, key, opt.Some(status), ErrNotFound)
			case "", "NotFound":
				if allowBodylessNotFound {
					return storeErr(op, key, opt.Some(status), ErrNotFound)
				}
			}
			return storeErr(op, key, opt.Some(status), errHTTPStatus)
		}
		if status >= http.StatusInternalServerError {
			return storeErr(op, key, opt.Some(status), ErrUnreachable)
		}
		return storeErr(op, key, opt.Some(status), errHTTPStatus)
	}
	switch code {
	case "NoSuchBucket":
		return storeErr(op, key, opt.Some(http.StatusNotFound), ErrBucketNotFound)
	case "NoSuchKey", "NoSuchUpload":
		return storeErr(op, key, opt.Some(http.StatusNotFound), ErrNotFound)
	case "NotFound":
		if allowBodylessNotFound {
			return storeErr(op, key, opt.Some(http.StatusNotFound), ErrNotFound)
		}
	}
	if isTransportError(err) {
		return storeErr(op, key, opt.None[int](), ErrUnreachable)
	}
	return storeErr(op, key, opt.None[int](), errRequestFailed)
}

func httpStatusCode(err error) (int, bool) {
	if respErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && respErr.Response != nil {
		if code := respErr.HTTPStatusCode(); code != 0 {
			return code, true
		}
	}
	return 0, false
}

func isConditionalHeaderError(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		return false
	}
	code := strings.ToLower(apiErr.ErrorCode())
	msg := strings.ToLower(apiErr.ErrorMessage())
	return strings.Contains(code, "conditional") ||
		strings.Contains(code, "unsupportedheader") ||
		strings.Contains(code, "notimplemented") ||
		strings.Contains(msg, "if-none-match") ||
		strings.Contains(msg, "conditional")
}
