// Package metrics holds the metrics that the server records, and serves them
// at /metrics.
package metrics

import (
	"fmt"
	"math"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/metrics"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/version"
)

// Registry holds the metrics that the server records. The generated package
// registers each of them, so the registry has no metric that is not in the
// list. A metric of the list that the server does not record is not
// registered, so /metrics does not return it.
type Registry struct {
	reg            *metrics.Registry
	rpcRequests    *metrics.OsmiaRpcRequestsTotalMetric
	rpcDuration    *metrics.OsmiaRpcRequestDurationSecondsMetric
	txCommits      *metrics.OsmiaTxCommitsTotalMetric
	txConflicts    *metrics.OsmiaTxConflictsTotalMetric
	txDuration     *metrics.OsmiaTxCommitDurationSecondsMetric
	txHistory      *metrics.OsmiaTxHistoryBytesMetric
	txLimited      *metrics.OsmiaTxHistoryLimitConflictsTotalMetric
	inProgress     *metrics.OsmiaQueriesActiveMetric
	records        *metrics.OsmiaIdempotencyRecordsMetric
	recordBytes    *metrics.OsmiaIdempotencyRecordBytesMetric
	commitlogFsync *metrics.OsmiaCommitlogFsyncDurationSecondsMetric
	commitlogGroup *metrics.OsmiaCommitlogGroupSizeMetric
	authFailures   *metrics.OsmiaAuthFailuresTotalMetric
	// tlsExpiry gives the expiry times of active TLS certificates. While nil,
	// osmia_tls_certificate_expiry_timestamp_seconds emits no series.
	tlsExpiry atomic.Pointer[func() []TLSCertExpiry]
	// storage returns the numbers of the metrics of the storage engine of
	// the Table / State layer. It is nil until the server opened the
	// storage.
	storage atomic.Pointer[func() (Storage, error)]
	// pending gives the value of osmia_checkpoint_pending_wal_bytes, and
	// snapshotAge the value of osmia_snapshot_oldest_age_seconds. Each is nil
	// until the server sets it, and its gauge is 0 then.
	pending     atomic.Pointer[func() int64]
	snapshotAge atomic.Pointer[func() time.Duration]
	// catalog gives the values of osmia_catalog_versions and
	// osmia_catalog_bytes. It is nil until the server sets it, and the
	// gauges are 0 then.
	catalog atomic.Pointer[catalogObserver]
	// shards gives the values of osmia_shards, osmia_shard_epoch,
	// osmia_shard_split_in_progress, osmia_catalog_version, and
	// osmia_catalog_sync_lag_versions.
	shards atomic.Pointer[func() Shards]
	// fencedTenants gives the values of osmia_fenced_tenants. It is nil
	// until the server sets it, and the gauge has no series then.
	fencedTenants atomic.Pointer[func() []FencedTenants]
	// buffers gives the values of the metrics osmia_buffer_* of the Streams
	// and the Queues. It is nil until the server sets it, and the metrics
	// have no series then.
	buffers atomic.Pointer[func() ([]Buffer, error)]
	// deliveries gives the values of the metrics osmia_delivery_* of the
	// Consumers and the Queues. It is nil until the server sets it, and the
	// metrics have no series then.
	deliveries atomic.Pointer[func() ([]Delivery, error)]
	// schedules gives the values of the metrics osmia_schedule_*. It is nil
	// until the server sets it, and the metrics have no series then.
	schedules atomic.Pointer[func() ([]Schedule, error)]
	// outbox gives the values of the metrics osmia_outbox_*. It is nil
	// until the server sets it.
	outbox atomic.Pointer[func() (Outbox, error)]
	// backgroundPaused gives the value of osmia_background_paused. It is nil
	// until the server sets it, and the gauge is 0 then.
	backgroundPaused atomic.Pointer[func() (bool, error)]
	// consumeStreams gives the value of osmia_consume_streams_active. It is
	// nil until the server sets it, and the gauge is 0 then.
	consumeStreams atomic.Pointer[func() int]
	// columnar gives the values of the metrics osmia_columnar_*.
	columnar columnarObserver
	// disk gives the values of the metrics osmia_disk_*.
	disk               atomic.Pointer[func() Disk]
	diskFreeRegistered atomic.Bool
	// backup gives the values of osmia_backup_pending_wal_bytes and
	// osmia_backup_lag_seconds.
	backup              atomic.Pointer[func() Backup]
	backupLagRegistered atomic.Bool
	// cloneStreams gives the value of osmia_clone_streams_active. It is nil
	// until the server attaches a clone source, and the gauge is 0 then.
	cloneStreams atomic.Pointer[func() int]
	// watches gives the values of osmia_watches_active,
	// osmia_watch_read_record_bytes, and osmia_watch_events_total.
	watches atomic.Pointer[func() Watches]
	// statementStats gives the leader-only values of
	// osmia_statement_stats_period_pairs and osmia_statement_stats_bytes.
	statementStats atomic.Pointer[func() []StatementStats]
	// tenantStats gives the leader-only values of
	// osmia_tenant_stats_period_tenants and osmia_tenant_stats_bytes.
	tenantStats atomic.Pointer[func() []TenantStats]
	// jobs gives the leader-only values of osmia_jobs and
	// osmia_job_records_bytes.
	jobs atomic.Pointer[func() ([]JobShardStats, error)]
	// tableTTL gives the leader-only values of osmia_table_ttl_*.
	tableTTL atomic.Pointer[func() ([]TableTTLStats, error)]
	// testBoundaryRules gives the value of osmia_test_boundary_rules in
	// --in-memory mode. It is registered on demand by ObserveTestBoundaryRules.
	testBoundaryRules      atomic.Pointer[func() int]
	testBoundaryRegistered atomic.Bool
	// memory gives the values of osmia_memory_bytes for counted memlimit Users.
	memory atomic.Pointer[memlimit.Budget]
	// heavyStatements gives the node-wide values of osmia_heavy_statement_*.
	heavyStatements atomic.Pointer[func() HeavyStatements]
	heavyWait       *metrics.OsmiaHeavyStatementWaitSecondsMetric
}

// catalogObserver gives the values of the gauges of the catalog: versions
// of osmia_catalog_versions, and bytes of osmia_catalog_bytes.
type catalogObserver struct {
	versions func() int
	bytes    func() (int64, error)
}

// NewRegistry returns a Registry with the metrics that the server records.
// logWriteFailures returns the number of log lines that the server could not
// write. memoryLimit is the memory limit that the process set, in bytes. 0, a
// negative limit, and math.MaxInt64, which is the memory limit of the Go
// runtime when there is no limit, mean no limit.
func NewRegistry(logWriteFailures func() uint64, memoryLimit int64) (*Registry, error) {
	r := &Registry{reg: metrics.NewRegistry()}
	build, err := r.reg.RegisterOsmiaBuildInfo()
	if err != nil {
		return nil, fmt.Errorf("register osmia_build_info: %w", err)
	}
	build.Set(version.String(), version.Commit(), version.GoVersion(), 1)
	if err := r.reg.RegisterOsmiaLogWriteFailuresTotalFunc(func() (float64, error) { return float64(logWriteFailures()), nil }); err != nil {
		return nil, fmt.Errorf("register osmia_log_write_failures_total: %w", err)
	}
	// The process sets the limit once at startup. No limit has no series.
	if memoryLimit > 0 && memoryLimit != math.MaxInt64 {
		if err := r.reg.RegisterOsmiaMemoryLimitBytesFunc(func() (float64, error) { return float64(memoryLimit), nil }); err != nil {
			return nil, fmt.Errorf("register osmia_memory_limit_bytes: %w", err)
		}
	}
	err = r.reg.RegisterOsmiaCheckpointPendingWalBytesFunc(func() (float64, error) {
		if f := r.pending.Load(); f != nil {
			return float64((*f)()), nil
		}
		return 0, nil
	})
	if err != nil {
		return nil, fmt.Errorf("register osmia_checkpoint_pending_wal_bytes: %w", err)
	}
	err = r.reg.RegisterOsmiaSnapshotOldestAgeSecondsFunc(func() (float64, error) {
		if f := r.snapshotAge.Load(); f != nil {
			return (*f)().Seconds(), nil
		}
		return 0, nil
	})
	if err != nil {
		return nil, fmt.Errorf("register osmia_snapshot_oldest_age_seconds: %w", err)
	}
	err = r.reg.RegisterOsmiaCatalogVersionsFunc(func() (float64, error) {
		if c := r.catalog.Load(); c != nil {
			return float64(c.versions()), nil
		}
		return 0, nil
	})
	if err != nil {
		return nil, fmt.Errorf("register osmia_catalog_versions: %w", err)
	}
	err = r.reg.RegisterOsmiaCatalogBytesFunc(func() (float64, error) {
		if c := r.catalog.Load(); c != nil {
			n, err := c.bytes()
			return float64(n), err
		}
		return 0, nil
	})
	if err != nil {
		return nil, fmt.Errorf("register osmia_catalog_bytes: %w", err)
	}
	if r.rpcRequests, err = r.reg.RegisterOsmiaRpcRequestsTotal(); err != nil {
		return nil, fmt.Errorf("register osmia_rpc_requests_total: %w", err)
	}
	if r.rpcDuration, err = r.reg.RegisterOsmiaRpcRequestDurationSeconds(); err != nil {
		return nil, fmt.Errorf("register osmia_rpc_request_duration_seconds: %w", err)
	}
	if r.txCommits, err = r.reg.RegisterOsmiaTxCommitsTotal(); err != nil {
		return nil, fmt.Errorf("register osmia_tx_commits_total: %w", err)
	}
	if r.txConflicts, err = r.reg.RegisterOsmiaTxConflictsTotal(); err != nil {
		return nil, fmt.Errorf("register osmia_tx_conflicts_total: %w", err)
	}
	if r.txDuration, err = r.reg.RegisterOsmiaTxCommitDurationSeconds(); err != nil {
		return nil, fmt.Errorf("register osmia_tx_commit_duration_seconds: %w", err)
	}
	if r.txHistory, err = r.reg.RegisterOsmiaTxHistoryBytes(); err != nil {
		return nil, fmt.Errorf("register osmia_tx_history_bytes: %w", err)
	}
	if r.txLimited, err = r.reg.RegisterOsmiaTxHistoryLimitConflictsTotal(); err != nil {
		return nil, fmt.Errorf("register osmia_tx_history_limit_conflicts_total: %w", err)
	}
	if r.inProgress, err = r.reg.RegisterOsmiaQueriesActive(); err != nil {
		return nil, fmt.Errorf("register osmia_queries_active: %w", err)
	}
	if r.records, err = r.reg.RegisterOsmiaIdempotencyRecords(); err != nil {
		return nil, fmt.Errorf("register osmia_idempotency_records: %w", err)
	}
	if r.recordBytes, err = r.reg.RegisterOsmiaIdempotencyRecordBytes(); err != nil {
		return nil, fmt.Errorf("register osmia_idempotency_record_bytes: %w", err)
	}
	if err := r.registerStorage(); err != nil {
		return nil, err
	}
	if err := r.registerCommitLog(); err != nil {
		return nil, err
	}
	if err := r.registerShards(); err != nil {
		return nil, err
	}
	if err := r.registerBuffers(); err != nil {
		return nil, err
	}
	if err := r.registerDeliveries(); err != nil {
		return nil, err
	}
	if err := registerWatches(r); err != nil {
		return nil, err
	}
	if err := r.registerSchedules(); err != nil {
		return nil, err
	}
	if err := r.registerOutbox(); err != nil {
		return nil, err
	}
	err = r.reg.RegisterOsmiaBackgroundPausedFunc(func() (float64, error) {
		read := r.backgroundPaused.Load()
		if read == nil {
			return 0, nil
		}
		paused, err := (*read)()
		if err != nil || !paused {
			return 0, err
		}
		return 1, nil
	})
	if err != nil {
		return nil, fmt.Errorf("register osmia_background_paused: %w", err)
	}
	if err := r.registerColumnar(); err != nil {
		return nil, err
	}
	if err := r.registerDisk(); err != nil {
		return nil, err
	}
	if err := r.registerBackup(); err != nil {
		return nil, err
	}
	if err := r.registerAuth(); err != nil {
		return nil, err
	}
	if err := registerStatementStats(r); err != nil {
		return nil, err
	}
	if err := registerTenantStats(r); err != nil {
		return nil, err
	}
	if err := registerJobs(r); err != nil {
		return nil, err
	}
	if err := registerTableTTL(r); err != nil {
		return nil, err
	}
	if err := registerHeavy(r); err != nil {
		return nil, err
	}
	if err := registerMemory(r); err != nil {
		return nil, err
	}
	if err := registerProcess(r.reg); err != nil {
		return nil, err
	}
	return r, nil
}

// Handler returns the handler that serves the metrics in the text format of
// Prometheus.
func (r *Registry) Handler() http.Handler { return r.reg.Handler() }

// RPCEnded counts one RPC that ended. method is the name of the RPC.
// grpcCode is the name of the gRPC code, such as "OK". reason is the reason
// of the error, or "" when there is none.
func (r *Registry) RPCEnded(method, grpcCode, reason string) {
	r.rpcRequests.Inc(method, grpcCode, reason)
}

// RPCTook records the time d that one RPC took.
func (r *Registry) RPCTook(method string, d time.Duration) {
	r.rpcDuration.Observe(method, d.Seconds())
}

// TxCommitted counts one transaction of the kind kind that committed. kind
// is a kind of system.queries, such as "BATCH_TX".
func (r *Registry) TxCommitted(kind string) { r.txCommits.Inc(kind) }

// TxConflicted counts one conflict of a transaction of the kind kind.
func (r *Registry) TxConflicted(kind string) { r.txConflicts.Inc(kind) }

// TxCommitTook records the time d from the request to commit a transaction
// until its commit was final.
func (r *Registry) TxCommitTook(d time.Duration) { r.txDuration.Observe(d.Seconds()) }

// TxHistoryLimitConflicted counts one conflict of a transaction of the kind
// kind because the history of the committed writes dropped an entry for its
// age or at its limit.
func (r *Registry) TxHistoryLimitConflicted(kind string) { r.txLimited.Inc(kind) }

// TxHistorySize records the size of the history of the committed writes.
func (r *Registry) TxHistorySize(bytes int64) { r.txHistory.Set(float64(bytes)) }

// InProgress records the number n of the transactions or the queries of the
// kind kind in progress. kind is a kind of system.queries, such as "QUERY".
func (r *Registry) InProgress(kind string, n int) { r.inProgress.Set(kind, float64(n)) }

// IdempotencyRecords records the number n of the records of the idempotency
// keys, and their size in the bytes of their keys and values.
func (r *Registry) IdempotencyRecords(n, bytes int64) {
	r.records.Set(float64(n))
	r.recordBytes.Set(float64(bytes))
}

// ObserveCheckpoint makes osmia_checkpoint_pending_wal_bytes return the
// value of pending: the size of the entries that the node applied after its
// last checkpoint.
func (r *Registry) ObserveCheckpoint(pending func() int64) { r.pending.Store(&pending) }

// ObserveSnapshots makes osmia_snapshot_oldest_age_seconds return the value
// of age: the age of the oldest live snapshot in the leader time.
func (r *Registry) ObserveSnapshots(age func() time.Duration) { r.snapshotAge.Store(&age) }

// ObserveCatalog makes osmia_catalog_versions return the value of versions:
// the number of the catalog versions whose decoded catalog the leader
// keeps, and osmia_catalog_bytes the value of bytes: the size of the newest
// catalog version.
func (r *Registry) ObserveCatalog(versions func() int, bytes func() (int64, error)) {
	r.catalog.Store(&catalogObserver{versions: versions, bytes: bytes})
}

// ObserveBackgroundPaused makes osmia_background_paused return 1 when read
// reports true and 0 otherwise.
func (r *Registry) ObserveBackgroundPaused(read func() (bool, error)) {
	r.backgroundPaused.Store(&read)
}
