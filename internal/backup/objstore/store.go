// Package objstore provides one object store interface over file:// (via a
// kernel-confined vfs.Root), s3:// (via AWS SDK v2 service/s3), and an
// in-memory store for tests.
//
// Invariants:
//   - All completed object keys are validated backupfmt.ObjectKey values.
//   - file:// stores stage temporary single-put files and multipart parts under
//     ".tmp/" inside a confined vfs.Root, so List excludes unfinished writes
//     while ListIncomplete discovers them for cleanup.
//   - A Store answers about a completed object only what a loss of power does
//     not change: an object that it shows stays, and an object that it does
//     not show stays away. s3:// keeps this by itself. A file:// store syncs
//     the directory of a name before it answers, when a stopped process or a
//     failed sync can have left the name not durable (durableNames). It takes
//     itself for the only writer of the destination, and does not make the
//     name of the root directory durable, which the operator made.
//   - A Reader promises nothing about a loss of power, so nothing may be
//     deleted, released, or published because of its answers.
//   - Returned errors omit raw URLs, query parameters, credentials, HTTP
//     headers, and backend error messages; StoreError carries only the
//     operation, optional backupfmt.ObjectKey, optional HTTP status code, and
//     a sanitized cause.
//   - Multipart uploads advance one part at a time with part size
//     max(8 MiB, ceil(size / 10,000)).
package objstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// MinMultipartPartSize is the minimum part size (8 MiB) chosen for
	// multipart uploads.
	MinMultipartPartSize int64 = 8 << 20
	// minS3PartSize is the S3 minimum size (5 MiB) for every non-final part of
	// a multipart upload.
	minS3PartSize int64 = 5 << 20
	// MaxMultipartParts is the S3 upper bound on parts per multipart upload.
	MaxMultipartParts int64 = 10_000
	// MaxSinglePutBytes is the S3 single PUT size limit (5 GiB).
	MaxSinglePutBytes int64 = 5 << 30
	// MaxListPageSize is the upper bound on keys returned by a single ListPage
	// or ListIncompletePage call.
	MaxListPageSize = 1000
)

// MultipartPartSize returns max(8 MiB, ceil(size / 10,000)) so any object
// larger than a single PUT can be uploaded within MaxMultipartParts parts.
func MultipartPartSize(size int64) (int64, error) {
	if size < 0 {
		return 0, fmt.Errorf("multipart part size: negative size %d", size)
	}
	if size == 0 {
		return MinMultipartPartSize, nil
	}
	part := size / MaxMultipartParts
	if size%MaxMultipartParts != 0 {
		part++
	}
	return max(MinMultipartPartSize, part), nil
}

// Sentinel errors wrapped by StoreError.
var (
	ErrAlreadyExists                = errors.New("backup object already exists")
	ErrConflict                     = errors.New("another request for the backup object ran at the same time")
	ErrNotFound                     = errors.New("backup object not found")
	ErrBucketNotFound               = errors.New("backup bucket not found")
	ErrConditionalCreateUnsupported = errors.New("backup destination does not support conditional create")
	ErrUnreachable                  = errors.New("backup destination is unreachable")

	errHTTPStatus       = errors.New("unexpected HTTP status")
	errInvalidArgument  = errors.New("invalid argument")
	errInvalidObjectKey = errors.New("unrecognized backup object key")
	errIOFailure        = errors.New("backup storage I/O failed")
	errPartMismatch     = errors.New("multipart part missing or checksum mismatch")
	errRequestFailed    = errors.New("backup request failed")
)

// Op names an object store operation.
type Op string

const (
	OpOpen            Op = "open"
	OpClose           Op = "close"
	OpPutExclusive    Op = "put_exclusive"
	OpPut             Op = "put"
	OpGet             Op = "get"
	OpGetRange        Op = "get_range"
	OpList            Op = "list"
	OpDelete          Op = "delete"
	OpStartMultipart  Op = "start_multipart"
	OpUploadPart      Op = "upload_part"
	OpListParts       Op = "list_parts"
	OpCompleteUpload  Op = "complete_multipart"
	OpListIncomplete  Op = "list_incomplete"
	OpAbortIncomplete Op = "abort_incomplete"
)

// UploadID identifies one unfinished upload or staged temporary file.
type UploadID string

// PartETag identifies the stored bytes of one uploaded multipart part.
type PartETag string

// PageCursor is an opaque pagination token for ListPage and ListIncompletePage.
type PageCursor string

// CompletedPart records one uploaded 1-based multipart part.
type CompletedPart struct {
	PartNumber int32
	ETag       PartETag
}

// ObjectInfo describes one completed object returned by List.
type ObjectInfo struct {
	Key  backupfmt.ObjectKey
	Size int64
}

// IncompleteUpload identifies one unfinished multipart upload or staged
// temporary file returned by ListIncomplete.
type IncompleteUpload struct {
	Key      backupfmt.ObjectKey
	UploadID UploadID
}

// ListPageResult holds one page of completed objects returned by ListPage.
// NextCursor holds a cursor when more objects may follow.
type ListPageResult struct {
	Objects    []ObjectInfo
	NextCursor opt.Val[PageCursor]
}

// ListIncompletePageResult holds one page of unfinished uploads returned by
// ListIncompletePage. NextCursor holds a cursor when more uploads may follow.
type ListIncompletePageResult struct {
	Uploads    []IncompleteUpload
	NextCursor opt.Val[PageCursor]
}

// MultipartUpload holds the handle needed to upload, list, complete, or abort
// a resumable multipart upload.
type MultipartUpload struct {
	Key      backupfmt.ObjectKey
	UploadID UploadID
	PartSize int64
}

// ConfigError reports an invalid backup URL or destination configuration.
// Callers map ConfigError to startup exit code 3.
type ConfigError struct {
	msg string
}

func (e *ConfigError) Error() string { return e.msg }

// StoreError describes a failed object store operation without exposing raw
// URLs, query parameters, credentials, or HTTP headers.
type StoreError struct {
	Op         Op
	Key        opt.Val[backupfmt.ObjectKey]
	StatusCode opt.Val[int]
	Cause      error
}

func (e *StoreError) Error() string {
	var b strings.Builder
	b.WriteString("backup ")
	b.WriteString(string(e.Op))
	if k, ok := e.Key.Get(); ok {
		b.WriteByte(' ')
		b.WriteString(k.IdentName())
	}
	if code, ok := e.StatusCode.Get(); ok {
		b.WriteString(" (HTTP ")
		b.WriteString(strconv.Itoa(code))
		b.WriteByte(')')
	}
	if e.Cause != nil {
		b.WriteString(": ")
		b.WriteString(e.Cause.Error())
	}
	return b.String()
}

func (e *StoreError) Unwrap() error { return e.Cause }

func storeErr(op Op, key opt.Val[backupfmt.ObjectKey], status opt.Val[int], cause error) error {
	return &StoreError{Op: op, Key: key, StatusCode: status, Cause: cause}
}

// Reader reads the completed objects of one destination, as a restore does. An
// answer holds only now: a loss of power can take a shown object away.
// Implementations are safe for concurrent use.
type Reader interface {
	Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error)
	GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) ([]byte, error)
	ListPage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListPageResult, error)
	Close() error
}

// Store persists backup objects under one destination. Implementations are safe
// for concurrent use.
//
// The answers of a Store about completed objects also hold after a loss of
// power. This covers the methods of Reader, List, ErrAlreadyExists of
// PutExclusive, and a Delete of an object that does not exist. When a Store
// cannot make an answer durable, it returns an error that is neither
// ErrNotFound nor ErrAlreadyExists. ListUploadedParts, ListIncomplete, and
// ListIncompletePage do not promise this: CompleteMultipart checks each part
// again, and an unfinished upload is only ever aborted.
//
// ErrConflict of PutExclusive does not say whether the object exists.
//
// A create can reach the destination after PutExclusive returned an error.
// PutExclusive can also send its request again after a failure, so the request
// can reach the destination twice, and the second time after the object of the
// first one was deleted. PutExclusiveOnce is the same create, but it sends its
// request at most once.
type Store interface {
	Reader
	PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error
	PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error
	Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
	Delete(ctx context.Context, key backupfmt.ObjectKey) error
	StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (MultipartUpload, error)
	UploadPart(ctx context.Context, upload MultipartUpload, partNumber int32, data []byte) (CompletedPart, error)
	ListUploadedParts(ctx context.Context, upload MultipartUpload) ([]CompletedPart, error)
	CompleteMultipart(ctx context.Context, upload MultipartUpload, parts []CompletedPart) error
	ListIncomplete(ctx context.Context, prefix string) ([]IncompleteUpload, error)
	ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListIncompletePageResult, error)
	AbortIncomplete(ctx context.Context, upload IncompleteUpload) error
}

// Options configures Open and OpenReader.
type Options struct {
	// FS backs file:// destinations and reads credential token files referenced
	// by s3:// environment variables. When nil, vfs.OS{} is used.
	FS vfs.FS
	// LookupEnv resolves S3 configuration environment variables. When nil, no
	// environment variables are read.
	LookupEnv func(string) (string, bool)
	// Transport overrides the HTTP round tripper for s3:// destinations.
	Transport http.RoundTripper
	// IsolateEnv builds S3 configuration solely from LookupEnv, disabling
	// shared config files, proxies, container and web-identity providers, and
	// IMDS. Ambient process environment variables and $HOME/.aws are never read
	// regardless of IsolateEnv.
	IsolateEnv bool
}

// Open parses rawURL and opens a file:// or s3:// Store.
func Open(ctx context.Context, rawURL string, opts Options) (Store, error) {
	dest, err := parseDestination(rawURL)
	if err != nil {
		return nil, err
	}
	switch d := dest.(type) {
	case fileDest:
		return openFile(opts.fileSystem(), d.dir)
	case s3Dest:
		return openS3(ctx, d, opts)
	default:
		return nil, &ConfigError{msg: "backup url: unsupported destination scheme"}
	}
}

// OpenReader parses rawURL and opens a file:// or s3:// destination only for
// reading. It writes nothing and syncs nothing.
func OpenReader(ctx context.Context, rawURL string, opts Options) (Reader, error) {
	dest, err := parseDestination(rawURL)
	if err != nil {
		return nil, err
	}
	switch d := dest.(type) {
	case fileDest:
		return openFileReader(opts.fileSystem(), d.dir)
	case s3Dest:
		return openS3(ctx, d, opts)
	default:
		return nil, &ConfigError{msg: "backup url: unsupported destination scheme"}
	}
}

func (o Options) fileSystem() vfs.FS {
	if o.FS == nil {
		return vfs.OS{}
	}
	return o.FS
}

func validateKey(op Op, key backupfmt.ObjectKey) error {
	if key == (backupfmt.ObjectKey{}) {
		return storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func validatePrefix(op Op, prefix string) error {
	if prefix == "" {
		return nil
	}
	if strings.HasPrefix(prefix, "/") {
		return storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
	}
	for i := range len(prefix) {
		c := prefix[i]
		if c == '\\' || c < 0x20 || c == 0x7f {
			return storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
		}
	}
	for seg := range strings.SplitSeq(prefix, "/") {
		if seg == ".." {
			return storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
		}
	}
	return nil
}

func normalizePageSize(op Op, maxKeys int) (int, error) {
	if maxKeys < 0 {
		return 0, storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
	}
	if maxKeys == 0 || maxKeys > MaxListPageSize {
		return MaxListPageSize, nil
	}
	return maxKeys, nil
}

func unwrapCursor(op Op, cursor opt.Val[PageCursor]) (PageCursor, bool, error) {
	cur, ok := cursor.Get()
	if ok && cur == "" {
		return "", false, storeErr(op, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidArgument)
	}
	return cur, ok, nil
}

// skipMark begins a cursor returned by SkipTo. No store continuation token and
// no object key begins with it.
const skipMark = "\x01"

// SkipTo returns a cursor with which ListPage goes on after name. The name does
// not need an object.
func SkipTo(name string) PageCursor { return PageCursor(skipMark + name) }

// skipped returns the name of a cursor returned by SkipTo.
func (c PageCursor) skipped() (string, bool) { return strings.CutPrefix(string(c), skipMark) }

// after returns the name after which a store using keys as cursors goes on.
func (c PageCursor) after() string {
	if name, ok := c.skipped(); ok {
		return name
	}
	return string(c)
}

func encodeIncompleteCursor(key, uploadID string) PageCursor {
	if uploadID == "" {
		return PageCursor(key)
	}
	return PageCursor(key + "\x00" + uploadID)
}

func decodeIncompleteCursor(cursor PageCursor) (key, uploadID string) {
	key, uploadID, _ = strings.Cut(string(cursor), "\x00")
	return key, uploadID
}

func validateRange(key backupfmt.ObjectKey, offset, n int64) error {
	if offset < 0 || n < 0 || (n > 0 && offset > math.MaxInt64-n) {
		return storeErr(OpGetRange, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func validatePartNumber(op Op, key backupfmt.ObjectKey, partNumber int32) error {
	if partNumber < 1 || int64(partNumber) > MaxMultipartParts {
		return storeErr(op, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func validateSinglePutSize(op Op, key backupfmt.ObjectKey, size int64) error {
	if size > MaxSinglePutBytes {
		return storeErr(op, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func validatePartSize(op Op, upload MultipartUpload, dataLen int64) error {
	if upload.PartSize < MinMultipartPartSize || dataLen > upload.PartSize {
		return storeErr(op, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func sortAndValidateParts(key backupfmt.ObjectKey, parts []CompletedPart) ([]CompletedPart, error) {
	if len(parts) == 0 {
		return nil, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	sorted := slices.Clone(parts)
	slices.SortFunc(sorted, func(a, b CompletedPart) int {
		return cmp.Compare(a.PartNumber, b.PartNumber)
	})
	var prev int32
	for _, p := range sorted {
		if err := validatePartNumber(OpCompleteUpload, key, p.PartNumber); err != nil {
			return nil, err
		}
		if p.PartNumber == prev || p.ETag == "" {
			return nil, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errInvalidArgument)
		}
		prev = p.PartNumber
	}
	return sorted, nil
}

func sliceRange(data []byte, offset, n int64) []byte {
	if n == 0 || offset >= int64(len(data)) {
		return []byte{}
	}
	end := min(offset+n, int64(len(data)))
	out := make([]byte, end-offset)
	copy(out, data[offset:end])
	return out
}
