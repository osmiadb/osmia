package objstore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

type memPart struct {
	data []byte
	etag PartETag
}

type memUpload struct {
	key      backupfmt.ObjectKey
	partSize int64
	parts    map[int32]memPart
}

// Mem is a deterministic in-memory Store for tests.
type Mem struct {
	mu                           sync.Mutex
	objects                      map[string][]byte
	uploads                      map[UploadID]*memUpload
	nextUpload                   uint64
	conditionalCreateUnsupported bool
}

// NewMem returns an empty in-memory Store.
func NewMem() *Mem {
	return &Mem{
		objects: map[string][]byte{},
		uploads: map[UploadID]*memUpload{},
	}
}

// SetConditionalCreateUnsupported toggles ErrConditionalCreateUnsupported on
// PutExclusive.
func (m *Mem) SetConditionalCreateUnsupported(unsupported bool) {
	m.mu.Lock()
	m.conditionalCreateUnsupported = unsupported
	m.mu.Unlock()
}

func (m *Mem) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpPutExclusive, key); err != nil {
		return err
	}
	if err := validateSinglePutSize(OpPutExclusive, key, int64(len(data))); err != nil {
		return err
	}
	if err := checkNetworkFault(OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.conditionalCreateUnsupported {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), ErrConditionalCreateUnsupported)
	}
	k := key.String()
	if _, exists := m.objects[k]; exists {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), ErrAlreadyExists)
	}
	m.objects[k] = bytes.Clone(data)
	return nil
}

// PutExclusiveOnce is PutExclusive, which sends nothing again.
func (m *Mem) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return m.PutExclusive(ctx, key, data)
}

func (m *Mem) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpPut, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpPut, key); err != nil {
		return err
	}
	if err := validateSinglePutSize(OpPut, key, int64(len(data))); err != nil {
		return err
	}
	if err := checkNetworkFault(OpPut, opt.Some(key)); err != nil {
		return err
	}
	m.mu.Lock()
	m.objects[key.String()] = bytes.Clone(data)
	m.mu.Unlock()
	return nil
}

func (m *Mem) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpGet, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpGet, key); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpGet, opt.Some(key)); err != nil {
		return nil, err
	}
	m.mu.Lock()
	data, ok := m.objects[key.String()]
	if ok {
		data = bytes.Clone(data)
	}
	m.mu.Unlock()
	if !ok {
		return nil, storeErr(OpGet, opt.Some(key), opt.None[int](), ErrNotFound)
	}
	if data == nil {
		return []byte{}, nil
	}
	return data, nil
}

func (m *Mem) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpGetRange, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpGetRange, key); err != nil {
		return nil, err
	}
	if err := validateRange(key, offset, n); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpGetRange, opt.Some(key)); err != nil {
		return nil, err
	}
	m.mu.Lock()
	data, ok := m.objects[key.String()]
	var out []byte
	if ok {
		out = sliceRange(data, offset, n)
	}
	m.mu.Unlock()
	if !ok {
		return nil, storeErr(OpGetRange, opt.Some(key), opt.None[int](), ErrNotFound)
	}
	return out, nil
}

func (m *Mem) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	var cursor opt.Val[PageCursor]
	for {
		page, err := m.ListPage(ctx, prefix, cursor, MaxListPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Objects...)
		if !page.NextCursor.IsSome() {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

func (m *Mem) ListPage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListPageResult, error) {
	if err := ctx.Err(); err != nil {
		return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), err)
	}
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
	m.mu.Lock()
	keys := slices.Sorted(maps.Keys(m.objects))
	out := make([]ObjectInfo, 0, min(len(keys), limit))
	var nextCursor opt.Val[PageCursor]
	for _, raw := range keys {
		if !strings.HasPrefix(raw, prefix) {
			continue
		}
		if hasCursor && raw <= cur.after() {
			continue
		}
		k, err := backupfmt.ParseObjectKey(raw)
		if err != nil {
			m.mu.Unlock()
			return ListPageResult{}, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
		}
		if len(out) == limit {
			nextCursor = opt.Some(PageCursor(out[limit-1].Key.String()))
			break
		}
		out = append(out, ObjectInfo{Key: k, Size: int64(len(m.objects[raw]))})
	}
	m.mu.Unlock()
	return ListPageResult{Objects: out, NextCursor: nextCursor}, nil
}

func (m *Mem) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpDelete, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpDelete, key); err != nil {
		return err
	}
	if err := checkNetworkFault(OpDelete, opt.Some(key)); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.objects, key.String())
	m.mu.Unlock()
	return nil
}

func (m *Mem) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (MultipartUpload, error) {
	if err := ctx.Err(); err != nil {
		return MultipartUpload{}, storeErr(OpStartMultipart, opt.Some(key), opt.None[int](), err)
	}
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
	m.mu.Lock()
	m.nextUpload++
	id := UploadID(fmt.Sprintf("mem-%016d", m.nextUpload))
	m.uploads[id] = &memUpload{key: key, partSize: partSize, parts: map[int32]memPart{}}
	m.mu.Unlock()
	return MultipartUpload{Key: key, UploadID: id, PartSize: partSize}, nil
}

func (m *Mem) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int32, data []byte) (CompletedPart, error) {
	if err := ctx.Err(); err != nil {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpUploadPart, upload.Key); err != nil {
		return CompletedPart{}, err
	}
	if err := validatePartNumber(OpUploadPart, upload.Key, partNumber); err != nil {
		return CompletedPart{}, err
	}
	if err := validatePartSize(OpUploadPart, upload, int64(len(data))); err != nil {
		return CompletedPart{}, err
	}
	if err := checkNetworkFault(OpUploadPart, opt.Some(upload.Key)); err != nil {
		return CompletedPart{}, err
	}
	sum := sha256.Sum256(data)
	etag := PartETag(hex.EncodeToString(sum[:]))
	m.mu.Lock()
	up, ok := m.uploads[upload.UploadID]
	if !ok || up.key != upload.Key {
		m.mu.Unlock()
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), ErrNotFound)
	}
	if upload.PartSize != up.partSize {
		m.mu.Unlock()
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	up.parts[partNumber] = memPart{data: bytes.Clone(data), etag: etag}
	m.mu.Unlock()
	return CompletedPart{PartNumber: partNumber, ETag: etag}, nil
}

func (m *Mem) ListUploadedParts(ctx context.Context, upload MultipartUpload) ([]CompletedPart, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpListParts, upload.Key); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpListParts, opt.Some(upload.Key)); err != nil {
		return nil, err
	}
	m.mu.Lock()
	up, ok := m.uploads[upload.UploadID]
	if !ok || up.key != upload.Key {
		m.mu.Unlock()
		return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), ErrNotFound)
	}
	nums := slices.Sorted(maps.Keys(up.parts))
	out := make([]CompletedPart, 0, len(nums))
	for _, num := range nums {
		out = append(out, CompletedPart{PartNumber: num, ETag: up.parts[num].etag})
	}
	m.mu.Unlock()
	return out, nil
}

func (m *Mem) CompleteMultipart(ctx context.Context, upload MultipartUpload, parts []CompletedPart) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpCompleteUpload, upload.Key); err != nil {
		return err
	}
	sorted, err := sortAndValidateParts(upload.Key, parts)
	if err != nil {
		return err
	}
	if err := checkNetworkFault(OpCompleteUpload, opt.Some(upload.Key)); err != nil {
		return err
	}
	m.mu.Lock()
	up, ok := m.uploads[upload.UploadID]
	if !ok || up.key != upload.Key {
		m.mu.Unlock()
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), ErrNotFound)
	}
	if upload.PartSize != up.partSize {
		m.mu.Unlock()
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	var buf bytes.Buffer
	for i, p := range sorted {
		stored, exists := up.parts[p.PartNumber]
		if !exists || stored.etag != p.ETag {
			m.mu.Unlock()
			return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), errPartMismatch)
		}
		if i < len(sorted)-1 && int64(len(stored.data)) < minS3PartSize {
			m.mu.Unlock()
			return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
		}
		buf.Write(stored.data)
	}
	m.objects[upload.Key.String()] = buf.Bytes()
	delete(m.uploads, upload.UploadID)
	m.mu.Unlock()
	return nil
}

func (m *Mem) ListIncomplete(ctx context.Context, prefix string) ([]IncompleteUpload, error) {
	var out []IncompleteUpload
	var cursor opt.Val[PageCursor]
	for {
		page, err := m.ListIncompletePage(ctx, prefix, cursor, MaxListPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Uploads...)
		if !page.NextCursor.IsSome() {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

func (m *Mem) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListIncompletePageResult, error) {
	if err := ctx.Err(); err != nil {
		return ListIncompletePageResult{}, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), err)
	}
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
	m.mu.Lock()
	var all []IncompleteUpload
	for id, up := range m.uploads {
		if !strings.HasPrefix(up.key.String(), prefix) {
			continue
		}
		all = append(all, IncompleteUpload{Key: up.key, UploadID: id})
	}
	m.mu.Unlock()
	slices.SortFunc(all, func(a, b IncompleteUpload) int {
		if c := cmp.Compare(a.Key.String(), b.Key.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	var keyMarker, idMarker string
	if hasCursor {
		keyMarker, idMarker = decodeIncompleteCursor(cur)
	}
	out := make([]IncompleteUpload, 0, min(len(all), limit))
	var nextCursor opt.Val[PageCursor]
	for _, u := range all {
		uk := u.Key.String()
		uid := string(u.UploadID)
		if hasCursor && (uk < keyMarker || (uk == keyMarker && uid <= idMarker)) {
			continue
		}
		if len(out) == limit {
			last := out[limit-1]
			nextCursor = opt.Some(encodeIncompleteCursor(last.Key.String(), string(last.UploadID)))
			break
		}
		out = append(out, u)
	}
	return ListIncompletePageResult{Uploads: out, NextCursor: nextCursor}, nil
}

func (m *Mem) AbortIncomplete(ctx context.Context, upload IncompleteUpload) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpAbortIncomplete, upload.Key); err != nil {
		return err
	}
	if err := checkNetworkFault(OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	m.mu.Lock()
	if up, ok := m.uploads[upload.UploadID]; ok && up.key == upload.Key {
		delete(m.uploads, upload.UploadID)
	}
	m.mu.Unlock()
	return nil
}

func (m *Mem) Close() error { return nil }
