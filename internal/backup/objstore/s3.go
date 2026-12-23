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
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

type s3Store struct {
	client     *s3.Client
	httpClient *http.Client
	bucket     string
	prefix     string
}

func openS3(ctx context.Context, dest s3Dest, opts Options) (*s3Store, error) {
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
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
	region := cmp.Or(lookupString(lookup, "AWS_REGION"), lookupString(lookup, "AWS_DEFAULT_REGION"))
	accessKey := lookupString(lookup, "AWS_ACCESS_KEY_ID")
	secretKey := lookupString(lookup, "AWS_SECRET_ACCESS_KEY")
	sessionToken := lookupString(lookup, "AWS_SESSION_TOKEN")
	if (accessKey == "") != (secretKey == "") {
		return nil, &ConfigError{msg: "backup s3 credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together"}
	}
	var creds aws.CredentialsProvider
	if accessKey != "" {
		creds = credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionToken)
	}
	var httpClient *http.Client
	if opts.Transport != nil {
		httpClient = &http.Client{Transport: opts.Transport}
	} else {
		httpClient = &http.Client{}
	}

	// Build aws.Config without config.LoadDefaultConfig because the SDK's
	// envConfig loader unconditionally reads os.Getenv. Every environment
	// variable is read exclusively through opts.LookupEnv.
	if !opts.IsolateEnv {
		configFile := lookupString(lookup, "AWS_CONFIG_FILE")
		credsFile := lookupString(lookup, "AWS_SHARED_CREDENTIALS_FILE")
		profile := cmp.Or(lookupString(lookup, "AWS_PROFILE"), lookupString(lookup, "AWS_DEFAULT_PROFILE"))
		if configFile != "" || credsFile != "" || profile != "" {
			sharedCfg, err := config.LoadSharedConfigProfile(ctx, cmp.Or(profile, config.DefaultSharedConfigProfile), func(o *config.LoadSharedConfigOptions) {
				if configFile != "" || credsFile != "" {
					if configFile != "" {
						o.ConfigFiles = []string{configFile}
					} else {
						o.ConfigFiles = []string{}
					}
					if credsFile != "" {
						o.CredentialsFiles = []string{credsFile}
					} else {
						o.CredentialsFiles = []string{}
					}
				}
			})
			if err != nil {
				return nil, &ConfigError{msg: "backup s3 configuration: failed to load shared AWS config"}
			}
			if region == "" {
				region = sharedCfg.Region
			}
			if creds == nil && sharedCfg.Credentials.HasKeys() {
				creds = credentials.StaticCredentialsProvider{Value: sharedCfg.Credentials}
			}
		}
		if creds == nil {
			// Set ClientEnableState and Endpoint explicitly so imds.NewFromConfig
			// does not fall back to os.Getenv.
			imdsClient := imds.NewFromConfig(aws.Config{HTTPClient: httpClient}, func(o *imds.Options) {
				o.ClientEnableState = imds.ClientEnabled
				o.Endpoint = "http://169.254.169.254"
			})
			creds = aws.NewCredentialsCache(ec2rolecreds.New(func(o *ec2rolecreds.Options) {
				o.Client = imdsClient
			}))
		}
	}
	if region == "" {
		return nil, &ConfigError{msg: "backup s3 configuration: AWS_REGION or AWS_DEFAULT_REGION must be set"}
	}

	cfg := aws.Config{
		Region:                     region,
		Credentials:                creds,
		HTTPClient:                 httpClient,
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
		client:     client,
		httpClient: httpClient,
		bucket:     dest.bucket,
		prefix:     dest.prefix,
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
	})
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
	if err := validatePrefix(OpList, prefix); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	fullPrefix := s.prefix + prefix
	var token *string
	var out []ObjectInfo
	for {
		in := &s3.ListObjectsV2Input{
			Bucket:            new(s.bucket),
			ContinuationToken: token,
		}
		if fullPrefix != "" {
			in.Prefix = new(fullPrefix)
		}
		resp, err := s.client.ListObjectsV2(ctx, in)
		if err != nil {
			return nil, classifyS3Error(OpList, opt.None[backupfmt.ObjectKey](), err, false)
		}
		for _, obj := range resp.Contents {
			if obj.Key == nil {
				return nil, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
			}
			k, ok := s.stripPrefix(*obj.Key)
			if !ok {
				return nil, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
			}
			var sz int64
			if obj.Size != nil {
				sz = *obj.Size
			}
			out = append(out, ObjectInfo{Key: k, Size: sz})
		}
		if resp.IsTruncated == nil || !*resp.IsTruncated {
			break
		}
		if resp.NextContinuationToken == nil || *resp.NextContinuationToken == "" {
			return nil, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		if token != nil && *resp.NextContinuationToken == *token {
			return nil, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		token = resp.NextContinuationToken
	}
	slices.SortFunc(out, func(a, b ObjectInfo) int {
		return cmp.Compare(a.Key.String(), b.Key.String())
	})
	return out, nil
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
	var prevMarker int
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
		nextNum, nerr := strconv.Atoi(*resp.NextPartNumberMarker)
		if nerr != nil || nextNum <= prevMarker {
			return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), errIOFailure)
		}
		prevMarker = nextNum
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
	if err := validatePrefix(OpListIncomplete, prefix); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	fullPrefix := s.prefix + prefix
	var keyMarker, idMarker *string
	var out []IncompleteUpload
	for {
		in := &s3.ListMultipartUploadsInput{
			Bucket:         new(s.bucket),
			KeyMarker:      keyMarker,
			UploadIdMarker: idMarker,
		}
		if fullPrefix != "" {
			in.Prefix = new(fullPrefix)
		}
		resp, err := s.client.ListMultipartUploads(ctx, in)
		if err != nil {
			return nil, classifyS3Error(OpListIncomplete, opt.None[backupfmt.ObjectKey](), err, false)
		}
		for _, up := range resp.Uploads {
			if up.Key == nil || up.UploadId == nil {
				return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
			}
			k, ok := s.stripPrefix(*up.Key)
			if !ok {
				return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
			}
			out = append(out, IncompleteUpload{Key: k, UploadID: UploadID(*up.UploadId)})
		}
		if resp.IsTruncated == nil || !*resp.IsTruncated {
			break
		}
		if resp.NextKeyMarker == nil || *resp.NextKeyMarker == "" {
			return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
		}
		nextKey := *resp.NextKeyMarker
		nextID := ""
		if resp.NextUploadIdMarker != nil {
			nextID = *resp.NextUploadIdMarker
		}
		if keyMarker != nil {
			prevKey := *keyMarker
			prevID := ""
			if idMarker != nil {
				prevID = *idMarker
			}
			if nextKey < prevKey || (nextKey == prevKey && nextID <= prevID) {
				return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), errIOFailure)
			}
		}
		keyMarker = resp.NextKeyMarker
		idMarker = resp.NextUploadIdMarker
	}
	slices.SortFunc(out, func(a, b IncompleteUpload) int {
		if c := cmp.Compare(a.Key.String(), b.Key.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	return out, nil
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
	s.httpClient.CloseIdleConnections()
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
		case http.StatusPreconditionFailed, http.StatusConflict:
			return storeErr(OpPutExclusive, key, opt.Some(status), ErrAlreadyExists)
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
