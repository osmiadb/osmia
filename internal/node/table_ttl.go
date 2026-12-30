package node

import (
	"bytes"
	"context"
	"log/slog"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/tablettl"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func newTableTTLShell(n *Node) *tablettl.Runner {
	dataIDs := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		dataIDs[i] = sh.id
	}
	return tablettl.New(n.o.Executor, dataIDs, n.stopOnFailure)
}

func tableTTLConfig(n *Node, metaProc *queryprocessor.Processor) tablettl.Config {
	coord := queryprocessor.NewJobCoordinator(metaProc)
	return tablettl.Config{
		Now:     func() ids.EpochMicros { return n.o.Clock.WallNow().EpochMicros() },
		WaitFor: n.uptime.WaitFor,
		ShardLeading: func(shardID ids.ShardID) bool {
			sh := n.byID[shardID]
			return sh != nil && sh.currentAdj() != nil
		},
		IsBackgroundPaused:      coord.IsBackgroundPaused,
		IsShardBackgroundPaused: coord.IsShardBackgroundPaused,
		IsDiskFull:              n.diskMon.IsDiskFull,
		ListShardTTLTables:      coord.ListShardTTLTables,
		ListTTLTableTenants:     coord.ListTTLTableTenants,
		IsTTLTenantFenced:       coord.IsTTLTenantFenced,
		ExecuteTTLChunk:         coord.ExecuteTTLChunk,
		ReportRowSkipped:        reportTableTTLSkip(n.o.Logger),
		ReportError:             reportTableTTLError(n.o.Logger),
	}
}

func tableTTLMetrics(n *Node) ([]metrics.TableTTLStats, error) {
	if n.tableTTL == nil {
		return nil, nil
	}
	return n.tableTTL.Metrics(), nil
}

func skipReasonMsg(r metrics.TableTTLSkipReason) dberr.Msg {
	switch r {
	case metrics.TableTTLSkipValueOutOfRange:
		return dberr.Sprintf("value_out_of_range")
	case metrics.TableTTLSkipCheckViolation:
		return dberr.Sprintf("check_violation")
	case metrics.TableTTLSkipUniqueViolation:
		return dberr.Sprintf("unique_violation")
	case metrics.TableTTLSkipNotNullViolation:
		return dberr.Sprintf("not_null_violation")
	case metrics.TableTTLSkipSizeLimit:
		return dberr.Sprintf("size_limit_exceeded")
	case metrics.TableTTLSkipSharedDataSize:
		return dberr.Sprintf("shared_data_size")
	case metrics.TableTTLSkipBufferFull:
		return dberr.Sprintf("buffer_full")
	case metrics.TableTTLSkipDivisionByZero:
		return dberr.Sprintf("division_by_zero")
	case metrics.TableTTLSkipInvalidValue:
		return dberr.Sprintf("invalid_value")
	case metrics.TableTTLSkipDependentsExist:
		return dberr.Sprintf("dependents_exist")
	default:
		return dberr.Sprintf("unknown")
	}
}

func reportTableTTLSkip(logger *logging.Logger) func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {
	return func(ctx context.Context, shardID ids.ShardID, schemaIdent, tableIdent dberr.Ident, reason metrics.TableTTLSkipReason) {
		if logger == nil {
			return
		}
		shardLabel := dberr.Sprintf("unknown")
		if sn, ok := shardmap.ShardNameOf(shardID); ok {
			shardLabel = dberr.Sprintf("%s", dberr.IdentOf(sn))
		}
		logger.Log(ctx, events.TableTtlRowSkipped(
			shardLabel,
			dberr.Sprintf("%s", schemaIdent),
			dberr.Sprintf("%s", tableIdent),
			skipReasonMsg(reason),
		))
	}
}

func reportTableTTLError(logger *logging.Logger) func(context.Context, ids.ShardID, ids.ObjectID, error) {
	return func(ctx context.Context, shardID ids.ShardID, tableID ids.ObjectID, err error) {
		if logger == nil {
			return
		}
		logger.Debug(ctx, "table TTL step failed",
			slog.Any("shard_id", shardMsg(shardID)),
			slog.Uint64("table_id", uint64(tableID)),
			slog.Any("error", halt.DetailMsg(err)))
	}
}

func closeTableTTL(r *tablettl.Runner) error {
	if r == nil {
		return nil
	}
	return r.Close()
}

func touchesTableTTLData(m logentry.Mutation) bool {
	switch m := m.(type) {
	case logentry.TablePut:
		return bytes.HasPrefix(m.Key, keys.TableRow.Tag()) || bytes.HasPrefix(m.Key, keys.TenantFence.Tag())
	case logentry.TableDelete:
		return bytes.HasPrefix(m.Key, keys.TableRow.Tag()) || bytes.HasPrefix(m.Key, keys.TenantFence.Tag())
	case logentry.TableDeleteRange:
		return true
	default:
		return false
	}
}

func touchesTableTTLUpdate(m logentry.Mutation) bool {
	put, ok := m.(logentry.TablePut)
	return ok && bytes.HasPrefix(put.Key, keys.TableRow.Tag())
}

func wakeTableTTLForApply(n *Node, sh *shardUnit, e logentry.Entry, catalogChanged bool) {
	if sh.id == shardmap.MetaID {
		if slices.ContainsFunc(e.Mutations, touchesControlState) {
			n.tableTTL.WakeAllData(false)
		}
		return
	}
	if e.TTLOrigin {
		// Delete-only TTL commits cannot introduce or shorten a deadline, but
		// column TTL replacements can alter columns read by the same row or by
		// dependent tables (including tenant tables referencing a SHARED row).
		if slices.ContainsFunc(e.Mutations, touchesTableTTLUpdate) {
			if sh.id == shardmap.GlobalID {
				n.tableTTL.WakeAllData(true)
				return
			}
			n.tableTTL.WakeShard(sh.id, false)
		}
		return
	}
	if catalogChanged || slices.ContainsFunc(e.Mutations, touchesTableTTLData) {
		if sh.id == shardmap.GlobalID {
			if catalogChanged {
				n.tableTTL.WakeAll()
				return
			}
			n.tableTTL.WakeAllData(true)
			return
		}
		n.tableTTL.WakeShard(sh.id, catalogChanged)
	}
}
