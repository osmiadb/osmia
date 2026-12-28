//go:build osmiatest

package objstore

import (
	"context"
	"net/http"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func checkNetworkFault(op Op, key opt.Val[backupfmt.ObjectKey]) error {
	if testport.Fault(testport.Network, testport.BackupDestinationUnreachable) {
		return storeErr(op, key, opt.None[int](), ErrUnreachable)
	}
	if op == OpPutExclusive && testport.Fault(testport.Network, testport.BackupDestinationConflict409) {
		return storeErr(op, key, opt.Some(http.StatusConflict), ErrConflict)
	}
	return nil
}

// FaultInjector decides whether a Store operation fails before reaching the
// wrapped Store. Returning nil lets the operation proceed.
type FaultInjector func(op Op, key opt.Val[backupfmt.ObjectKey]) error

// Fault wraps a Store and consults its FaultInjector before every operation.
type Fault struct {
	inner  Store
	inject FaultInjector
}

// NewFault returns a Fault store wrapping inner.
func NewFault(inner Store, inject FaultInjector) *Fault {
	return &Fault{inner: inner, inject: inject}
}

func (f *Fault) check(op Op, key opt.Val[backupfmt.ObjectKey]) error {
	if f.inject == nil {
		return nil
	}
	return f.inject(op, key)
}

func (f *Fault) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := f.check(OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	return f.inner.PutExclusive(ctx, key, data)
}

func (f *Fault) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := f.check(OpPutExclusive, opt.Some(key)); err != nil {
		return err
	}
	return f.inner.PutExclusiveOnce(ctx, key, data)
}

func (f *Fault) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if err := f.check(OpPut, opt.Some(key)); err != nil {
		return err
	}
	return f.inner.Put(ctx, key, data)
}

func (f *Fault) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if err := f.check(OpGet, opt.Some(key)); err != nil {
		return nil, err
	}
	return f.inner.Get(ctx, key)
}

func (f *Fault) GetRange(ctx context.Context, key backupfmt.ObjectKey, offset, n int64) ([]byte, error) {
	if err := f.check(OpGetRange, opt.Some(key)); err != nil {
		return nil, err
	}
	return f.inner.GetRange(ctx, key, offset, n)
}

func (f *Fault) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := f.check(OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	return f.inner.List(ctx, prefix)
}

func (f *Fault) ListPage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListPageResult, error) {
	if err := f.check(OpList, opt.None[backupfmt.ObjectKey]()); err != nil {
		return ListPageResult{}, err
	}
	return f.inner.ListPage(ctx, prefix, cursor, maxKeys)
}

func (f *Fault) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	if err := f.check(OpDelete, opt.Some(key)); err != nil {
		return err
	}
	return f.inner.Delete(ctx, key)
}

func (f *Fault) StartMultipart(ctx context.Context, key backupfmt.ObjectKey, totalSize int64) (MultipartUpload, error) {
	if err := f.check(OpStartMultipart, opt.Some(key)); err != nil {
		return MultipartUpload{}, err
	}
	return f.inner.StartMultipart(ctx, key, totalSize)
}

func (f *Fault) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int32, data []byte) (CompletedPart, error) {
	if err := f.check(OpUploadPart, opt.Some(upload.Key)); err != nil {
		return CompletedPart{}, err
	}
	return f.inner.UploadPart(ctx, upload, partNumber, data)
}

func (f *Fault) ListUploadedParts(ctx context.Context, upload MultipartUpload) ([]CompletedPart, error) {
	if err := f.check(OpListParts, opt.Some(upload.Key)); err != nil {
		return nil, err
	}
	return f.inner.ListUploadedParts(ctx, upload)
}

func (f *Fault) CompleteMultipart(ctx context.Context, upload MultipartUpload, parts []CompletedPart) error {
	if err := f.check(OpCompleteUpload, opt.Some(upload.Key)); err != nil {
		return err
	}
	return f.inner.CompleteMultipart(ctx, upload, parts)
}

func (f *Fault) ListIncomplete(ctx context.Context, prefix string) ([]IncompleteUpload, error) {
	if err := f.check(OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return nil, err
	}
	return f.inner.ListIncomplete(ctx, prefix)
}

func (f *Fault) ListIncompletePage(ctx context.Context, prefix string, cursor opt.Val[PageCursor], maxKeys int) (ListIncompletePageResult, error) {
	if err := f.check(OpListIncomplete, opt.None[backupfmt.ObjectKey]()); err != nil {
		return ListIncompletePageResult{}, err
	}
	return f.inner.ListIncompletePage(ctx, prefix, cursor, maxKeys)
}

func (f *Fault) AbortIncomplete(ctx context.Context, upload IncompleteUpload) error {
	if err := f.check(OpAbortIncomplete, opt.Some(upload.Key)); err != nil {
		return err
	}
	return f.inner.AbortIncomplete(ctx, upload)
}

func (f *Fault) Close() error {
	return f.inner.Close()
}
