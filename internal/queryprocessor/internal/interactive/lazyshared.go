package interactive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// lazyShared pins the SHARED-table projection snapshot on first SHARED-table
// read inside an interactive transaction.
type lazyShared struct {
	ref      sharedrefs.RefAccess
	snaps    *snapshots.Registry
	catch    func(ctx context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error
	ctx      context.Context
	local    *snapshots.Handle
	floor    logentry.LSN
	pinned   *snapshots.Handle
	verified map[ids.ObjectID]struct{}
	expire   func(error)
}

var _ txn.Snapshot = (*lazyShared)(nil)

func (l *lazyShared) Columnar() (txn.ColumnarReader, bool) { return nil, false }

func errSharedMoved() error {
	return dberr.New(reasons.TxConflict, "the transaction read a SHARED table that a transaction that committed after its begin changed, or whose definition changed; run the transaction again from its begin")
}

func (l *lazyShared) verify(key []byte) error {
	id, ok := keyroute.RowDataTable(key)
	if l.pinned == nil {
		if err := l.ref.Ref().Wait(l.ctx, l.floor); err != nil {
			return err
		}
		pinned, err := l.ref.RefSnapshot()
		if err != nil {
			return err
		}
		if ver := l.local.CatalogVersion(); pinned.CatalogVersion() < ver {
			if err := pinned.Close(); err != nil {
				return err
			}
			if pinned, err = l.catchUp(ver); err != nil {
				return err
			}
		}
		if pinned.CatalogVersion() != l.local.CatalogVersion() {
			return errors.Join(errSharedMoved(), pinned.Close())
		}
		l.pinned = pinned
		if l.expire != nil {
			l.snaps.Watch(pinned.Entry(), snapshots.HolderTransaction, l.expire)
		}
	}
	if !ok {
		return nil
	}
	if _, done := l.verified[id]; done {
		return nil
	}
	spans := []keyspace.Span{tablekey.TableRowGroupSpan(id), tablekey.IndexEntryGroupSpan(id), tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)}
	reads := make([]commitrequest.Range, len(spans))
	for i, sp := range spans {
		reads[i] = commitrequest.Range{Lower: sp.Start, Upper: sp.End}
	}
	if _, _, conflict := l.ref.Ref().Check(l.floor, reads); conflict {
		return errSharedMoved()
	}
	if l.verified == nil {
		l.verified = map[ids.ObjectID]struct{}{}
	}
	l.verified[id] = struct{}{}
	return nil
}

func (l *lazyShared) catchUp(ver logentry.LSN) (*snapshots.Handle, error) {
	if err := l.catch(l.ctx, ver, shardmap.GlobalID); err != nil {
		return nil, err
	}
	if _, err := l.ref.Ref().ReadIndex(l.ctx); err != nil {
		return nil, err
	}
	return l.ref.RefSnapshot()
}

func (l *lazyShared) Get(key []byte) ([]byte, bool, error) {
	if err := l.verify(key); err != nil {
		return nil, false, err
	}
	return l.pinned.Get(key)
}

func (l *lazyShared) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.Scan(lower, upper, fn)
}

func (l *lazyShared) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.ScanReverse(lower, upper, fn)
}

func (l *lazyShared) Cursor() (cursor.RangeCursor, error) { return &lazyCursor{l: l}, nil }

func (l *lazyShared) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	return nil, fmt.Errorf("read the event at position %d of the stream %d: the snapshot of the SHARED tables holds no event", pos, id)
}

func (l *lazyShared) LSN() logentry.LSN {
	if l.pinned == nil {
		return l.floor
	}
	return l.pinned.LSN()
}

func (l *lazyShared) Taken() time.Time {
	if l.pinned == nil {
		return l.local.Taken()
	}
	return l.pinned.Taken()
}

func (l *lazyShared) Catalog() *catalog.Version { return l.local.Catalog() }

func (l *lazyShared) Check() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Check()
}

func (l *lazyShared) Close() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Close()
}

type lazyCursor struct {
	l *lazyShared
	c cursor.RangeCursor
}

func (c *lazyCursor) open(lower []byte) error {
	if err := c.l.verify(lower); err != nil {
		return err
	}
	if c.c != nil {
		return nil
	}
	cur, err := c.l.pinned.Cursor()
	if err != nil {
		return err
	}
	c.c = cur
	return nil
}

func (c *lazyCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.Scan(lower, upper, fn)
}

func (c *lazyCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.ScanReverse(lower, upper, fn)
}

func (c *lazyCursor) Close() error {
	if c.c == nil {
		return nil
	}
	return c.c.Close()
}
