package objstore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	tmpDirName      = ".tmp"
	singleTmpPrefix = "p."
	multiTmpPrefix  = "m."
	partFilePrefix  = "part-"
	partHeaderSize  = sha256.Size
	copyBufSize     = 32 << 10
)

type fileStore struct {
	root vfs.Root

	// dirMu serializes top-down directory creation and parent SyncDir calls so
	// concurrent writers never observe a newly created ancestor before its
	// parent directory entry is durable. syncedDirs caches only bounded
	// structural directories whose parent entry SyncDir has succeeded;
	// ensureDir always calls Stat before consulting syncedDirs and evicts a
	// missing entry together with its descendants.
	dirMu      sync.Mutex
	syncedDirs map[string]struct{}

	mu     sync.Mutex
	closed bool
}

func openFile(fsys vfs.FS, dir string) (*fileStore, error) {
	root, err := vfs.OpenRoot(fsys, dir)
	if err != nil {
		return nil, storeErr(OpOpen, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(err))
	}
	return &fileStore{root: root, syncedDirs: make(map[string]struct{})}, nil
}

func (f *fileStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) (err error) {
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
	tmpName, err := makeUploadID(singleTmpPrefix, key)
	if err != nil {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), err)
	}
	tmpRel := path.Join(tmpDirName, string(tmpName))
	if err := f.writeSyncedFile(OpPutExclusive, key, tmpRel, data); err != nil {
		return err
	}
	if err := f.ensureParent(OpPutExclusive, key); err != nil {
		return f.cleanupTmp(err, tmpRel)
	}
	if lerr := f.root.Link(tmpRel, key.String()); lerr != nil {
		return f.cleanupTmp(storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), mapFileErr(lerr)), tmpRel)
	}
	if rerr := f.root.Remove(tmpRel); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), mapFileErr(rerr))
	}
	if serr := f.syncParent(key.String()); serr != nil {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	if serr := f.root.SyncDir(tmpDirName); serr != nil {
		return storeErr(OpPutExclusive, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	return nil
}

func (f *fileStore) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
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
	tmpName, err := makeUploadID(singleTmpPrefix, key)
	if err != nil {
		return storeErr(OpPut, opt.Some(key), opt.None[int](), err)
	}
	tmpRel := path.Join(tmpDirName, string(tmpName))
	if err := f.writeSyncedFile(OpPut, key, tmpRel, data); err != nil {
		return err
	}
	if err := f.ensureParent(OpPut, key); err != nil {
		return f.cleanupTmp(err, tmpRel)
	}
	if rerr := f.root.Rename(tmpRel, key.String()); rerr != nil {
		return f.cleanupTmp(storeErr(OpPut, opt.Some(key), opt.None[int](), mapFileErr(rerr)), tmpRel)
	}
	if serr := f.syncParent(key.String()); serr != nil {
		return storeErr(OpPut, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	if serr := f.root.SyncDir(tmpDirName); serr != nil {
		return storeErr(OpPut, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	return nil
}

func (f *fileStore) Get(ctx context.Context, key backupfmt.ObjectKey) (data []byte, err error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpGet, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpGet, key); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpGet, opt.Some(key)); err != nil {
		return nil, err
	}
	file, err := f.root.Open(key.String())
	if err != nil {
		return nil, storeErr(OpGet, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	defer func() {
		if cerr := file.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpGet, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	data, err = io.ReadAll(file)
	if err != nil {
		return nil, storeErr(OpGet, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	return data, nil
}

func (f *fileStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) (data []byte, err error) {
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
	file, err := f.root.Open(key.String())
	if err != nil {
		return nil, storeErr(OpGetRange, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	defer func() {
		if cerr := file.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpGetRange, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, storeErr(OpGetRange, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	size := info.Size()
	if n == 0 || offset >= size {
		return []byte{}, nil
	}
	want := min(n, size-offset)
	buf := make([]byte, want)
	readN, rerr := file.ReadAt(buf, offset)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return nil, storeErr(OpGetRange, opt.Some(key), opt.None[int](), mapFileErr(rerr))
	}
	return buf[:readN], nil
}

func (f *fileStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), err)
	}
	if err := validatePrefix(OpList, prefix); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	return f.listSorted(ctx, prefix)
}

func (f *fileStore) ListPage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListPageResult, error) {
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
	all, err := f.listSorted(ctx, prefix)
	if err != nil {
		return ListPageResult{}, err
	}
	out := make([]ObjectInfo, 0, min(len(all), limit))
	var nextCursor opt.Val[PageCursor]
	for _, obj := range all {
		if hasCursor && obj.Key.String() <= string(cur) {
			continue
		}
		if len(out) == limit {
			nextCursor = opt.Some(PageCursor(out[limit-1].Key.String()))
			break
		}
		out = append(out, obj)
	}
	return ListPageResult{Objects: out, NextCursor: nextCursor}, nil
}

func (f *fileStore) listSorted(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	if err := f.walkDir(ctx, ".", prefix, &out); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b ObjectInfo) int {
		return cmp.Compare(a.Key.String(), b.Key.String())
	})
	return out, nil
}

func (f *fileStore) walkDir(ctx context.Context, dir, prefix string, out *[]ObjectInfo) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), err)
	}
	names, err := f.root.List(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(err))
	}
	for _, name := range names {
		if dir == "." && name == tmpDirName {
			continue
		}
		var rel string
		if dir == "." {
			rel = name
		} else {
			rel = dir + "/" + name
		}
		info, serr := f.root.Stat(rel)
		if errors.Is(serr, fs.ErrNotExist) {
			continue
		}
		if serr != nil {
			return storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(serr))
		}
		if info.IsDir() {
			if prefix != "" && !strings.HasPrefix(rel+"/", prefix) && !strings.HasPrefix(prefix, rel+"/") {
				continue
			}
			if err := f.walkDir(ctx, rel, prefix, out); err != nil {
				return err
			}
			continue
		}
		if !strings.HasPrefix(rel, prefix) {
			continue
		}
		k, perr := backupfmt.ParseObjectKey(rel)
		if perr != nil {
			return storeErr(OpList, opt.None[backupfmt.ObjectKey](), opt.None[int](), errInvalidObjectKey)
		}
		*out = append(*out, ObjectInfo{Key: k, Size: info.Size()})
	}
	return nil
}

func (f *fileStore) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpDelete, opt.Some(key), opt.None[int](), err)
	}
	if err := validateKey(OpDelete, key); err != nil {
		return err
	}
	if err := checkNetworkFault(OpDelete, opt.Some(key)); err != nil {
		return err
	}
	err := f.root.Remove(key.String())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return storeErr(OpDelete, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	if serr := f.syncParent(key.String()); serr != nil && !errors.Is(serr, fs.ErrNotExist) {
		return storeErr(OpDelete, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	return nil
}

func (f *fileStore) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (MultipartUpload, error) {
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
	uploadID, err := makeUploadID(multiTmpPrefix, key)
	if err != nil {
		return MultipartUpload{}, storeErr(OpStartMultipart, opt.Some(key), opt.None[int](), err)
	}
	if err := f.ensureDir(OpStartMultipart, opt.Some(key), path.Join(tmpDirName, string(uploadID))); err != nil {
		return MultipartUpload{}, err
	}
	return MultipartUpload{Key: key, UploadID: uploadID, PartSize: partSize}, nil
}

func (f *fileStore) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int32, data []byte) (CompletedPart, error) {
	if err := ctx.Err(); err != nil {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpUploadPart, upload.Key); err != nil {
		return CompletedPart{}, err
	}
	if err := validatePartNumber(OpUploadPart, upload.Key, partNumber); err != nil {
		return CompletedPart{}, err
	}
	if err := validateUploadIDForKey(OpUploadPart, upload.Key, upload.UploadID, multiTmpPrefix); err != nil {
		return CompletedPart{}, err
	}
	if err := validatePartSize(OpUploadPart, upload, int64(len(data))); err != nil {
		return CompletedPart{}, err
	}
	if err := checkNetworkFault(OpUploadPart, opt.Some(upload.Key)); err != nil {
		return CompletedPart{}, err
	}
	dirRel := path.Join(tmpDirName, string(upload.UploadID))
	if _, err := f.root.Stat(dirRel); err != nil {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	sum := sha256.Sum256(data)
	partName := formatPartName(partNumber)
	partTmpName, err := makePartTmpName(partName)
	if err != nil {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), err)
	}
	partTmp := path.Join(dirRel, partTmpName)
	partFinal := path.Join(dirRel, partName)
	if err := f.writePartFile(upload.Key, partTmp, sum, data); err != nil {
		return CompletedPart{}, err
	}
	if err := f.root.Rename(partTmp, partFinal); err != nil {
		return CompletedPart{}, f.cleanupTmp(storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), mapFileErr(err)), partTmp)
	}
	if err := f.root.SyncDir(dirRel); err != nil {
		return CompletedPart{}, storeErr(OpUploadPart, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	return CompletedPart{PartNumber: partNumber, ETag: PartETag(hex.EncodeToString(sum[:]))}, nil
}

func (f *fileStore) ListUploadedParts(ctx context.Context, upload MultipartUpload) ([]CompletedPart, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpListParts, upload.Key); err != nil {
		return nil, err
	}
	if err := validateUploadIDForKey(OpListParts, upload.Key, upload.UploadID, multiTmpPrefix); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpListParts, opt.Some(upload.Key)); err != nil {
		return nil, err
	}
	dirRel := path.Join(tmpDirName, string(upload.UploadID))
	names, err := f.root.List(dirRel)
	if err != nil {
		return nil, storeErr(OpListParts, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	var out []CompletedPart
	for _, name := range names {
		partNum, ok := parsePartName(name)
		if !ok {
			continue
		}
		sum, err := f.readPartDigest(upload.Key, path.Join(dirRel, name))
		if err != nil {
			return nil, err
		}
		out = append(out, CompletedPart{PartNumber: partNum, ETag: PartETag(hex.EncodeToString(sum[:]))})
	}
	slices.SortFunc(out, func(a, b CompletedPart) int {
		return cmp.Compare(a.PartNumber, b.PartNumber)
	})
	return out, nil
}

func (f *fileStore) CompleteMultipart(ctx context.Context, upload MultipartUpload, parts []CompletedPart) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpCompleteUpload, upload.Key); err != nil {
		return err
	}
	if err := validateUploadIDForKey(OpCompleteUpload, upload.Key, upload.UploadID, multiTmpPrefix); err != nil {
		return err
	}
	sorted, err := sortAndValidateParts(upload.Key, parts)
	if err != nil {
		return err
	}
	if err := checkNetworkFault(OpCompleteUpload, opt.Some(upload.Key)); err != nil {
		return err
	}
	dirRel := path.Join(tmpDirName, string(upload.UploadID))
	if _, err := f.root.Stat(dirRel); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	stagingID, err := makeUploadID(singleTmpPrefix, upload.Key)
	if err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), err)
	}
	stagingRel := path.Join(tmpDirName, string(stagingID))
	if err := f.assembleParts(upload.Key, dirRel, stagingRel, sorted); err != nil {
		return f.cleanupTmp(err, stagingRel)
	}
	if err := f.ensureParent(OpCompleteUpload, upload.Key); err != nil {
		return f.cleanupTmp(err, stagingRel)
	}
	if err := f.root.Rename(stagingRel, upload.Key.String()); err != nil {
		return f.cleanupTmp(storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), mapFileErr(err)), stagingRel)
	}
	if err := f.syncParent(upload.Key.String()); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	if err := f.removeUploadDir(dirRel); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	if err := f.root.SyncDir(tmpDirName); err != nil {
		return storeErr(OpCompleteUpload, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	return nil
}

func (f *fileStore) ListIncomplete(ctx context.Context, prefix string) ([]IncompleteUpload, error) {
	if err := ctx.Err(); err != nil {
		return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), err)
	}
	if err := validatePrefix(OpListIncomplete, prefix); err != nil {
		return nil, err
	}
	if err := checkNetworkFault(OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	return f.listIncompleteSorted(prefix)
}

func (f *fileStore) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListIncompletePageResult, error) {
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
	all, err := f.listIncompleteSorted(prefix)
	if err != nil {
		return ListIncompletePageResult{}, err
	}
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

func (f *fileStore) listIncompleteSorted(prefix string) ([]IncompleteUpload, error) {
	names, err := f.root.List(tmpDirName)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, storeErr(OpListIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(err))
	}
	var out []IncompleteUpload
	for _, name := range names {
		id := UploadID(name)
		key, ok := decodeUploadIDKey(id)
		if !ok {
			continue
		}
		if !strings.HasPrefix(key.String(), prefix) {
			continue
		}
		out = append(out, IncompleteUpload{Key: key, UploadID: id})
	}
	slices.SortFunc(out, func(a, b IncompleteUpload) int {
		if c := cmp.Compare(a.Key.String(), b.Key.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.UploadID, b.UploadID)
	})
	return out, nil
}

func (f *fileStore) AbortIncomplete(ctx context.Context, upload IncompleteUpload) error {
	if err := ctx.Err(); err != nil {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), err)
	}
	if err := validateKey(OpAbortIncomplete, upload.Key); err != nil {
		return err
	}
	decoded, ok := decodeUploadIDKey(upload.UploadID)
	if !ok || decoded != upload.Key {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), errInvalidArgument)
	}
	if err := checkNetworkFault(OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	rel := path.Join(tmpDirName, string(upload.UploadID))
	var err error
	if strings.HasPrefix(string(upload.UploadID), multiTmpPrefix) {
		err = f.removeUploadDir(rel)
	} else {
		err = f.root.Remove(rel)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), mapFileErr(err))
	}
	if serr := f.root.SyncDir(tmpDirName); serr != nil && !errors.Is(serr, fs.ErrNotExist) {
		return storeErr(OpAbortIncomplete, opt.Some(upload.Key), opt.None[int](), mapFileErr(serr))
	}
	return nil
}

func (f *fileStore) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	if err := f.root.Close(); err != nil {
		return storeErr(OpClose, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(err))
	}
	return nil
}

func (f *fileStore) writeSyncedFile(op Op, key backupfmt.ObjectKey, rel string, data []byte) (err error) {
	if err := f.ensureDir(op, opt.Some(key), tmpDirName); err != nil {
		return err
	}
	file, err := f.root.Create(rel)
	if err != nil {
		return storeErr(op, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	closed := false
	defer func() {
		if closed {
			return
		}
		if cerr := file.Close(); cerr != nil {
			err = errors.Join(err, storeErr(op, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	if _, werr := file.Write(data); werr != nil {
		return f.cleanupTmp(storeErr(op, opt.Some(key), opt.None[int](), mapFileErr(werr)), rel)
	}
	if serr := file.Sync(); serr != nil {
		return f.cleanupTmp(storeErr(op, opt.Some(key), opt.None[int](), mapFileErr(serr)), rel)
	}
	closed = true
	if cerr := file.Close(); cerr != nil {
		return f.cleanupTmp(storeErr(op, opt.Some(key), opt.None[int](), mapFileErr(cerr)), rel)
	}
	return nil
}

func (f *fileStore) writePartFile(key backupfmt.ObjectKey, rel string, sum [sha256.Size]byte, data []byte) (err error) {
	file, err := f.root.Create(rel)
	if err != nil {
		return storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	closed := false
	defer func() {
		if closed {
			return
		}
		if cerr := file.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	if _, werr := file.Write(sum[:]); werr != nil {
		return f.cleanupTmp(storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(werr)), rel)
	}
	if _, werr := file.Write(data); werr != nil {
		return f.cleanupTmp(storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(werr)), rel)
	}
	if serr := file.Sync(); serr != nil {
		return f.cleanupTmp(storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(serr)), rel)
	}
	closed = true
	if cerr := file.Close(); cerr != nil {
		return f.cleanupTmp(storeErr(OpUploadPart, opt.Some(key), opt.None[int](), mapFileErr(cerr)), rel)
	}
	return nil
}

func (f *fileStore) readPartDigest(key backupfmt.ObjectKey, rel string) (sum [sha256.Size]byte, err error) {
	file, err := f.root.Open(rel)
	if err != nil {
		return sum, storeErr(OpListParts, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	defer func() {
		if cerr := file.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpListParts, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	if _, rerr := io.ReadFull(file, sum[:]); rerr != nil {
		return sum, storeErr(OpListParts, opt.Some(key), opt.None[int](), errPartMismatch)
	}
	return sum, nil
}

func (f *fileStore) assembleParts(key backupfmt.ObjectKey, dirRel, stagingRel string, parts []CompletedPart) (err error) {
	dst, err := f.root.Create(stagingRel)
	if err != nil {
		return storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	closed := false
	defer func() {
		if closed {
			return
		}
		if cerr := dst.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	buf := make([]byte, copyBufSize)
	for i, p := range parts {
		n, err := f.copyVerifiedPart(key, path.Join(dirRel, formatPartName(p.PartNumber)), p.ETag, dst, buf)
		if err != nil {
			return err
		}
		if i < len(parts)-1 && n < minS3PartSize {
			return storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errInvalidArgument)
		}
	}
	if serr := dst.Sync(); serr != nil {
		return storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(serr))
	}
	closed = true
	if cerr := dst.Close(); cerr != nil {
		return storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(cerr))
	}
	return nil
}

func (f *fileStore) copyVerifiedPart(key backupfmt.ObjectKey, partRel string, wantETag PartETag, dst vfs.File, buf []byte) (written int64, err error) {
	src, err := f.root.Open(partRel)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errPartMismatch)
		}
		return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(err))
	}
	defer func() {
		if cerr := src.Close(); cerr != nil {
			err = errors.Join(err, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(cerr)))
		}
	}()
	var storedSum [sha256.Size]byte
	if _, rerr := io.ReadFull(src, storedSum[:]); rerr != nil {
		return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errPartMismatch)
	}
	if PartETag(hex.EncodeToString(storedSum[:])) != wantETag {
		return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errPartMismatch)
	}
	h := sha256.New()
	written, cerr := io.CopyBuffer(io.MultiWriter(dst, h), src, buf)
	if cerr != nil {
		return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), mapFileErr(cerr))
	}
	if !bytes.Equal(h.Sum(nil), storedSum[:]) {
		return 0, storeErr(OpCompleteUpload, opt.Some(key), opt.None[int](), errPartMismatch)
	}
	return written, nil
}

func (f *fileStore) ensureParent(op Op, key backupfmt.ObjectKey) error {
	return f.ensureDir(op, opt.Some(key), path.Dir(key.String()))
}

// ensureDir creates each missing directory segment in dirRel one level at a
// time and syncs its parent directory before descending. It always Stats each
// segment so externally removed directories are recreated and re-synced;
// syncedDirs only skips redundant parent SyncDir calls for existing bounded
// structural directories.
func (f *fileStore) ensureDir(op Op, key opt.Val[backupfmt.ObjectKey], dirRel string) error {
	cleaned := path.Clean(dirRel)
	if cleaned == "." || cleaned == "" {
		return nil
	}
	f.dirMu.Lock()
	defer f.dirMu.Unlock()
	cur := "."
	for seg := range strings.SplitSeq(cleaned, "/") {
		next := seg
		if cur != "." {
			next = cur + "/" + seg
		}
		info, err := f.root.Stat(next)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return storeErr(op, key, opt.None[int](), mapFileErr(err))
			}
			f.forgetSyncedDirLocked(next)
			if merr := f.root.MkdirAll(next); merr != nil {
				return storeErr(op, key, opt.None[int](), mapFileErr(merr))
			}
		} else if !info.IsDir() {
			f.forgetSyncedDirLocked(next)
			return storeErr(op, key, opt.None[int](), errIOFailure)
		} else if _, ok := f.syncedDirs[next]; ok {
			cur = next
			continue
		}
		if serr := f.root.SyncDir(cur); serr != nil {
			return storeErr(op, key, opt.None[int](), mapFileErr(serr))
		}
		if isCacheableDir(next) {
			f.syncedDirs[next] = struct{}{}
		}
		cur = next
	}
	return nil
}

// isCacheableDir reports whether dirRel is a bounded structural directory
// whose parent entry durability may be cached in syncedDirs. Per-upload
// directories under ".tmp/" and per-base directories under
// "shards/<id>/bases/" are excluded so syncedDirs stays O(shards).
func isCacheableDir(dirRel string) bool {
	switch dirRel {
	case tmpDirName, "watermarks", "shards":
		return true
	}
	rest, ok := strings.CutPrefix(dirRel, "shards/")
	if !ok {
		return false
	}
	shard, sub, hasSub := strings.Cut(rest, "/")
	if !hasSub {
		return shard != ""
	}
	switch sub {
	case "objects", "bases", "wal":
		return true
	default:
		return false
	}
}

func (f *fileStore) forgetSyncedDirLocked(dirRel string) {
	cleaned := path.Clean(dirRel)
	prefix := cleaned + "/"
	maps.DeleteFunc(f.syncedDirs, func(k string, _ struct{}) bool {
		return k == cleaned || strings.HasPrefix(k, prefix)
	})
}

func (f *fileStore) syncParent(rel string) error {
	return f.root.SyncDir(path.Dir(rel))
}

func (f *fileStore) cleanupTmp(baseErr error, rel string) error {
	if rerr := f.root.Remove(rel); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
		return errors.Join(baseErr, storeErr(OpAbortIncomplete, opt.None[backupfmt.ObjectKey](), opt.None[int](), mapFileErr(rerr)))
	}
	return baseErr
}

func (f *fileStore) removeUploadDir(dirRel string) error {
	names, err := f.root.List(dirRel)
	if err != nil {
		return err
	}
	for _, name := range names {
		if rerr := f.root.Remove(path.Join(dirRel, name)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return rerr
		}
	}
	if err := f.root.Remove(dirRel); err != nil {
		return err
	}
	return nil
}

func mapFileErr(err error) error {
	switch {
	case errors.Is(err, fs.ErrExist):
		return ErrAlreadyExists
	case errors.Is(err, fs.ErrNotExist):
		return ErrNotFound
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return errIOFailure
	}
}

func makeUploadID(prefix string, key backupfmt.ObjectKey) (UploadID, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", errIOFailure
	}
	enc := base64.RawURLEncoding.EncodeToString([]byte(key.String()))
	return UploadID(prefix + hex.EncodeToString(raw[:]) + "." + enc), nil
}

func decodeUploadIDKey(id UploadID) (backupfmt.ObjectKey, bool) {
	s := string(id)
	rest, ok := strings.CutPrefix(s, singleTmpPrefix)
	if !ok {
		rest, ok = strings.CutPrefix(s, multiTmpPrefix)
	}
	if !ok {
		return backupfmt.ObjectKey{}, false
	}
	tok, enc, ok := strings.Cut(rest, ".")
	if !ok || len(tok) != 16 || strings.ContainsAny(enc, "/\\") {
		return backupfmt.ObjectKey{}, false
	}
	for i := range len(tok) {
		c := tok[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return backupfmt.ObjectKey{}, false
		}
	}
	raw, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return backupfmt.ObjectKey{}, false
	}
	key, err := backupfmt.ParseObjectKey(string(raw))
	if err != nil {
		return backupfmt.ObjectKey{}, false
	}
	return key, true
}

func validateUploadIDForKey(op Op, key backupfmt.ObjectKey, id UploadID, wantPrefix string) error {
	if !strings.HasPrefix(string(id), wantPrefix) {
		return storeErr(op, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	decoded, ok := decodeUploadIDKey(id)
	if !ok || decoded != key {
		return storeErr(op, opt.Some(key), opt.None[int](), errInvalidArgument)
	}
	return nil
}

func makePartTmpName(partName string) (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", errIOFailure
	}
	return partName + "." + hex.EncodeToString(raw[:]) + ".tmp", nil
}

func formatPartName(partNumber int32) string {
	return fmt.Sprintf("%s%05d", partFilePrefix, partNumber)
}

func parsePartName(name string) (int32, bool) {
	numStr, ok := strings.CutPrefix(name, partFilePrefix)
	if !ok || len(numStr) != 5 {
		return 0, false
	}
	n, err := strconv.ParseInt(numStr, 10, 32)
	if err != nil || n < 1 || n > MaxMultipartParts {
		return 0, false
	}
	return int32(n), true
}
