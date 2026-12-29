package multiview

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

// writtenOnceRef is a projection that another transaction writes the key
// written while the query opens its shards the first time.
type writtenOnceRef struct {
	written []byte
	views   int
}

func (r *writtenOnceRef) ReadIndex(context.Context) (logentry.LSN, error) { return 1, nil }
func (r *writtenOnceRef) PublishedLSN() logentry.LSN                      { return 1 }
func (r *writtenOnceRef) Wait(context.Context, logentry.LSN) error        { return nil }

func (r *writtenOnceRef) View() (snapshots.View, error) {
	r.views++
	return &trackedCloseView{}, nil
}

func (r *writtenOnceRef) Check(_ logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	moved := r.views == 1 && slices.ContainsFunc(reads, func(read commitrequest.Range) bool {
		return keyspace.Span{Start: read.Lower, End: read.Upper}.Contains(r.written)
	})
	return commitrequest.Conflict, 0, moved
}

func TestOpenCrossShardsRetriesAfterAWriteToAnyRowData(t *testing.T) {
	const id = catalog.ObjectID(42)
	all := keyspace.AllTenants()
	ix, err := tablekey.IndexEntrySpan(id, 1, all)
	if err != nil {
		t.Fatal(err)
	}
	unique, err := tablekey.UniqueEntrySpan(id, 1, all)
	if err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.Unix(10, 0) }
	monoNow := func() clock.Mono { return clock.MonoFromElapsed(0) }
	for name, span := range map[string]keyspace.Span{
		"row":          tablekey.TableRowGroupSpan(id),
		"index entry":  ix,
		"unique entry": unique,
		"row ID map":   tablekey.RowIdMapGroupSpan(id),
	} {
		ref := &writtenOnceRef{written: append(slices.Clone(span.Start), 1)}
		role, err := sharedrefs.MetaShard(ref)
		if err != nil {
			t.Fatal(err)
		}
		access, ok := sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:              role,
			Snapshots:         snapshots.NewRegistry(monoNow),
			Catalogs:          catalog.NewVersions(),
			Now:               now,
			MonoNow:           monoNow,
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		}).CrossRef()
		if !ok {
			t.Fatal("the coordinator of the Meta Shard has no CrossRef")
		}
		snap, _, err := openCrossShards(t.Context(), access, monoNow, nil, []catalog.ObjectID{id}, 1)
		if err != nil {
			t.Fatalf("%s: openCrossShards: %v", name, err)
		}
		snap.CloseView(nil)
		if ref.views != 2 {
			t.Errorf("%s: openCrossShards took %d snapshots of the projection, want 2", name, ref.views)
		}
	}
}
