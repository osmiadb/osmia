package queryprocessor

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/tableproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// UnreadableJobStateError reports a job, progress, control-state, shard-map, or
// catalog key/value decode or structural consistency failure encountered while
// coordinating background jobs. It never wraps ctx.Err(), raw storage scan/get
// I/O errors, or View.Close() errors. It unwraps to a *dberr.Error with
// reasons.Internal whose detail names only typed object, job, and shard
// identifiers.
type UnreadableJobStateError struct {
	dbErr *dberr.Error
}

// Error returns the safe operator description naming the unreadable record.
func (e *UnreadableJobStateError) Error() string { return e.dbErr.Detail() }

// Unwrap returns the underlying *dberr.Error (reasons.Internal).
func (e *UnreadableJobStateError) Unwrap() error { return e.dbErr }

type unreadableCause struct {
	msg dberr.Msg
	err error
}

func (c unreadableCause) Error() string { return c.msg.String() }
func (c unreadableCause) Unwrap() error { return c.err }

func newUnreadableJobState(msg dberr.Msg, cause error) error {
	return &UnreadableJobStateError{
		dbErr: dberr.Internal(unreadableCause{msg: msg, err: cause}),
	}
}

func unreadableKey(shardID ids.ShardID, ks keys.Kind, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s key on shard %s", dberr.IdentOf(ks), shardMsg(shardID)), cause)
}

func unreadableJobRecord(shardID ids.ShardID, ks keys.Kind, jobID opt.Val[ids.JobID], cause error) error {
	if jid, ok := jobID.Get(); ok {
		return newUnreadableJobState(dberr.Sprintf("unreadable %s record for job %s on shard %s", dberr.IdentOf(ks), dberr.IdentOf(jid), shardMsg(shardID)), cause)
	}
	return newUnreadableJobState(dberr.Sprintf("unreadable %s record on shard %s", dberr.IdentOf(ks), shardMsg(shardID)), cause)
}

func unreadableJobProgress(shardID ids.ShardID, tt ids.TenantTypeID, bucket uint16, jobID ids.JobID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s record for job %s (tenant type %d, bucket %d) on shard %s", dberr.IdentOf(keys.JobProgress), dberr.IdentOf(jobID), uint64(tt), bucket, shardMsg(shardID)), cause)
}

func unreadableJobRowCursor(shardID ids.ShardID, jobID ids.JobID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s row cursor for job %s on shard %s", dberr.IdentOf(keys.JobData), dberr.IdentOf(jobID), shardMsg(shardID)), cause)
}

func unreadableJobPayload(shardID ids.ShardID, jobID ids.JobID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s payload for job %s on shard %s", dberr.IdentOf(keys.JobData), dberr.IdentOf(jobID), shardMsg(shardID)), cause)
}

func unreadableJobParams(shardID ids.ShardID, jobID ids.JobID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s parameters for job %s on shard %s", dberr.IdentOf(keys.JobData), dberr.IdentOf(jobID), shardMsg(shardID)), cause)
}

func unreadableControlState(shardID ids.ShardID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s record on shard %s", dberr.IdentOf(keys.ControlState), shardMsg(shardID)), cause)
}

func unreadableShardMap(cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s record on shard %s", dberr.IdentOf(keys.ShardMap), shardMsg(shardmap.MetaID)), cause)
}

func unreadableCatalogObject(shardID ids.ShardID, ce *catalog.CorruptObjectError) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable catalog entry on shard %s: %s", shardMsg(shardID), ce.Msg()), ce)
}

func unreadableTableDescriptor(shardID ids.ShardID, tableID ids.ObjectID, cause error) error {
	return newUnreadableJobState(dberr.Sprintf("unreadable %s record for table %d on shard %s", dberr.IdentOf(keys.Descriptor), uint64(tableID), shardMsg(shardID)), cause)
}

func readControlState(shardID ids.ShardID, get func([]byte) ([]byte, bool, error)) (catalog.ControlState, error) {
	raw, found, err := get(keyspace.ControlStateKey())
	if err != nil || !found {
		return catalog.ControlState{}, err
	}
	st, err := catalog.DecodeControlState(raw)
	if err != nil {
		return catalog.ControlState{}, unreadableControlState(shardID, err)
	}
	return st, nil
}

func wrapCatalogErr(shardID ids.ShardID, err error) error {
	if ce, ok := errors.AsType[*catalog.CorruptObjectError](err); ok {
		return unreadableCatalogObject(shardID, ce)
	}
	return err
}

func wrapTableProjReadErr(shardID ids.ShardID, err error) error {
	if ec, ok := errors.AsType[tableproj.ReadWithCloseError](err); ok {
		if re, isRead := errors.AsType[tableproj.ReadError](ec.Err); isRead {
			return errors.Join(unreadableTableProjErr(shardID, re), ec.CloseErr)
		}
		return errors.Join(ec.Err, ec.CloseErr)
	}
	if re, ok := errors.AsType[tableproj.ReadError](err); ok {
		return unreadableTableProjErr(shardID, re)
	}
	return err
}

func unreadableTableProjErr(shardID ids.ShardID, re tableproj.ReadError) error {
	return tableproj.MatchReadError(re, tableproj.ReadErrorCases[error]{
		UnreadableDescriptor: func(e tableproj.UnreadableDescriptor) error {
			if id, ok := e.TableID.Get(); ok {
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record for table %d on shard %s", dberr.IdentOf(keys.Descriptor), uint64(id), shardMsg(shardID)),
					e,
				)
			}
			return newUnreadableJobState(
				dberr.Sprintf("unreadable %s key on shard %s", dberr.IdentOf(keys.Descriptor), shardMsg(shardID)),
				e,
			)
		},
		UnreadableName: func(e tableproj.UnreadableName) error {
			nsID, hasNS := e.NamespaceID.Get()
			if !hasNS {
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s key on shard %s", dberr.IdentOf(keys.Name), shardMsg(shardID)),
					e,
				)
			}
			schema, hasSchema := e.Schema.Get()
			obj, hasObj := e.Object.Get()
			switch {
			case hasSchema && hasObj:
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record for %s in namespace %d on shard %s", dberr.IdentOf(keys.Name), dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(obj)), uint64(nsID), shardMsg(shardID)),
					e,
				)
			case hasSchema && nsID == catalog.NoNamespace:
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record for schema %s in namespace %d on shard %s", dberr.IdentOf(keys.Name), dberr.IdentOf(schema), uint64(nsID), shardMsg(shardID)),
					e,
				)
			case hasSchema:
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record in schema %s (namespace %d) on shard %s", dberr.IdentOf(keys.Name), dberr.IdentOf(schema), uint64(nsID), shardMsg(shardID)),
					e,
				)
			case hasObj:
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record for object %s in namespace %d on shard %s", dberr.IdentOf(keys.Name), dberr.IdentOf(obj), uint64(nsID), shardMsg(shardID)),
					e,
				)
			default:
				return newUnreadableJobState(
					dberr.Sprintf("unreadable %s record in namespace %d on shard %s", dberr.IdentOf(keys.Name), uint64(nsID), shardMsg(shardID)),
					e,
				)
			}
		},
		MissingDescriptor: func(e tableproj.MissingDescriptor) error {
			return newUnreadableJobState(
				dberr.Sprintf("missing %s record for table %d on shard %s", dberr.IdentOf(keys.Descriptor), uint64(e.TableID), shardMsg(shardID)),
				e,
			)
		},
	})
}

func readJobDescriptor(shardID ids.ShardID, cat catalog.Reader, id ids.ObjectID) (catalog.Descriptor, bool, error) {
	d, found, err := cat.Descriptor(id)
	if err != nil {
		return nil, false, wrapCatalogErr(shardID, err)
	}
	return d, found, nil
}

func readJobTable(shardID ids.ShardID, tx *txn.Tx, id ids.ObjectID) (*catalog.Table, bool, error) {
	tbl, found, err := exec.OnlineDDLTable(tx, id)
	if err != nil {
		return nil, false, wrapCatalogErr(shardID, err)
	}
	return tbl, found, nil
}
