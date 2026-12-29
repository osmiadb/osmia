//go:build osmiatest

package testport

// PortKind is the port that takes a name of the registry.
type PortKind uint8

// The ports that take the names. The zero value is not a port.
const (
	PortDiskFault PortKind = iota + 1
	PortClockFault
	PortNetworkFault
	PortScene
	PortDefect
)

// String returns the name of the port, as an error shows it, or "" for a
// value that is not a port.
func (k PortKind) String() string {
	switch k {
	case PortDiskFault:
		return "disk fault"
	case PortClockFault:
		return "clock fault"
	case PortNetworkFault:
		return "network fault"
	case PortScene:
		return "scene"
	case PortDefect:
		return "defect"
	}
	return ""
}

// Entry is one name of the registry.
type Entry struct {
	// Name is the name that the port takes.
	Name string
	// GoIdent is the identifier of the constant of the name.
	GoIdent string
	// Kind is the port that takes the name.
	Kind PortKind
	// Description says what the name does in the test-only build.
	Description string
}

// faultPorts maps each kind of fault to the port of its names.
var faultPorts = map[FaultKind]PortKind{
	Disk:    PortDiskFault,
	Clock:   PortClockFault,
	Network: PortNetworkFault,
}

// names maps each name of the registry to the port that takes it.
var names = func() map[string]PortKind {
	m := map[string]PortKind{}
	for _, e := range registry {
		m[e.Name] = e.Kind
	}
	return m
}()

// registry is the closed list of the names that the ports take, in the
// order of their ports. Only a name in it can reach a port, so a test
// cannot turn on a point that the code does not have.
var registry = []Entry{
	{Name: StopWait, GoIdent: "StopWait", Kind: PortClockFault, Description: "The wait for the requests in progress after `SIGTERM` passes its limit at once"},
	{Name: StopLine, GoIdent: "StopLine", Kind: PortClockFault, Description: "The limit of the time for which a stop waits for the write of its log line passes at once"},
	{Name: ShortBatchLimit, GoIdent: "ShortBatchLimit", Kind: PortClockFault, Description: "The limit of the run time of a short batch passes at once, so each batch counts as long"},
	{Name: DiskStall, GoIdent: "DiskStall", Kind: PortClockFault, Description: "The limit of a write or a sync on the disk passes at once"},
	{Name: OsClock, GoIdent: "OsClock", Kind: PortClockFault, Description: "The first clock request of the test sets the clock of the operating system, as the server reads it, to a time, and stops it there. Then it moves only when a clock request sets it to a time or advances it"},
	{Name: IdempotencyRemovalTurn, GoIdent: "IdempotencyRemovalTurn", Kind: PortClockFault, Description: "The leader waits between two removals of the expired records of the idempotency keys until the test lets it go on, in place of the time between them"},
	{Name: DeliveryExpiryHold, GoIdent: "DeliveryExpiryHold", Kind: PortClockFault, Description: "While the fault is on, the leader ends no delivery whose `ack_wait` passed, and a Consumer with such a delivery delivers no event, so a request after a move of the clock past the deadline of a delivery comes before the end of the delivery"},
	{Name: PromotionHold, GoIdent: "PromotionHold", Kind: PortClockFault, Description: "While the fault is on, the pass of the transitions over time sends no request whose work is to make the scheduled events of a Stream visible. The leader still makes a scheduled event whose time came visible before it decides any request that references the Stream of the event, such as a batch that reads its events, or a request that the pass sends to delete the events of the Stream whose `max_age` passed"},
	{Name: DropSyncHold, GoIdent: "DropSyncHold", Kind: PortClockFault, Description: "While the fault is on, the retirement pass skips syncing dropped Streams, Queues, Consumers, and Schedules from Meta to Data Shards, leaving Data Shards to catch up on a later request, DDL, or restart via catalog.Diff"},
	{Name: WatchBeforeRegister, GoIdent: "WatchBeforeRegister", Kind: PortClockFault, Description: "While the fault is on, Watch pauses after closing its Phase 1 snapshot and releasing slotgate.KindQuery and before calling RegisterProvisional, allowing tests to force gap commits deterministically"},
	{Name: WatchPhase1Hold, GoIdent: "WatchPhase1Hold", Kind: PortClockFault, Description: "While the fault is on, Watch pauses during Phase 1 while holding its snapshot and inflight system.queries entry and before closing Phase 1 or registering in system.watches; unblocks promptly when its context cancels"},
	{Name: WatchApplyHold, GoIdent: "WatchApplyHold", Kind: PortClockFault, Description: "While the fault is on, data shard and Global Shard State Machine apply pauses immediately before Apply, keeping committed entries pending and unapplied for Watch watermark and pending-lane tests"},
	{Name: SyncStall, GoIdent: "SyncStall", Kind: PortDiskFault, Description: "Each sync on the disk blocks while the fault is on, as on a disk that stalls"},
	{Name: StartupStall, GoIdent: "StartupStall", Kind: PortDiskFault, Description: "The server waits before it opens the storage, as a long replay of the WAL would"},
	{Name: BatchHold, GoIdent: "BatchHold", Kind: PortDiskFault, Description: "One batch waits after its reads and before the check of its conflicts, as a batch whose reads are slow would. The other batches do not wait"},
	{Name: IdempotencyKeyWait, GoIdent: "IdempotencyKeyWait", Kind: PortDiskFault, Description: "A request with an idempotency key that another transaction holds blocks before it waits for that transaction, while the fault is on"},
	{Name: BatchHoldAll, GoIdent: "BatchHoldAll", Kind: PortDiskFault, Description: "Each batch waits after its reads and before the check of its conflicts, as batches whose reads are slow would"},
	{Name: OutboxAckHold, GoIdent: "OutboxAckHold", Kind: PortDiskFault, Description: "The delivery of the outboxes waits after the receiver stored a group of events of `EMIT ASYNC INTO` and before the sender removes them from its outbox, while the fault is on, as a sender whose disk stalls there would"},
	{Name: DiskSpace, GoIdent: "DiskSpace", Kind: PortDiskFault, Description: "Controls simulated free space and capacity limits on the data directory through the space control request"},
	{Name: CommitApplyHold, GoIdent: "CommitApplyHold", Kind: PortDiskFault, Description: "Holds a tracked commit immediately after Adjudicator Commit returns and before LeaveCommit runs, so KILL QUERY deterministically races commit completion"},
	{Name: BackfillChunkHold, GoIdent: "BackfillChunkHold", Kind: PortDiskFault, Description: "Holds an ADD INDEX backfill worker immediately after committing and applying a non-final CursorAfterRow chunk"},
	{Name: JobChunkCommitHold, GoIdent: "JobChunkCommitHold", Kind: PortDiskFault, Description: "Holds ExecuteDDLChunk immediately before submitting a non-alone chunk commit to the Adjudicator"},
	{Name: JobFinalizeHold, GoIdent: "JobFinalizeHold", Kind: PortDiskFault, Description: "Holds the Meta DDL stage driver immediately before calling FinalizeDDLJob so KILL JOB deterministically races finalization"},
	{Name: DMLJobRegisterHold, GoIdent: "DMLJobRegisterHold", Kind: PortDiskFault, Description: "Holds single-partition DML job registration after acquiring table_job_lease and before committing active_dml_job so DROP TABLE deterministically races registration"},
	{Name: BackupDestinationUnreachable, GoIdent: "BackupDestinationUnreachable", Kind: PortNetworkFault, Description: "Makes backup object store operations fail as if the backup destination cannot be reached"},
	{Name: BackupDestinationConflict409, GoIdent: "BackupDestinationConflict409", Kind: PortNetworkFault, Description: "Makes backup object store conditional creates fail with HTTP 409 conflict semantics"},
	{Name: BackupBaseUploadHold, GoIdent: "BackupBaseUploadHold", Kind: PortNetworkFault, Description: "Pauses a backup base checkpoint upload before writing manifest.pb while the fault is on"},
	{Name: BackupBaseHold, GoIdent: "BackupBaseHold", Kind: PortNetworkFault, Description: "Pauses a backup base checkpoint immediately after HoldShardCheckpoint returns while the fault is on"},
	{Name: CloneStreamHold, GoIdent: "CloneStreamHold", Kind: PortNetworkFault, Description: "Pauses an online clone stream after streaming shard bases and before reserving the closed cut while the fault is on"},
	{Name: DiskFullAllowsWrites, GoIdent: "DiskFullAllowsWrites", Kind: PortDefect, Description: "Allows writes marked DiskFullRejectClient to commit while the disk is below disk_write_stop_bytes"},
	{Name: DiskFullBlocksReclaim, GoIdent: "DiskFullBlocksReclaim", Kind: PortDefect, Description: "Rejects writes marked DiskFullAdmitClient with DISK_FULL while the disk is below disk_write_stop_bytes"},
	{Name: ServeTwice, GoIdent: "ServeTwice", Kind: PortDefect, Description: "The server begins to serve a second time after it began to serve"},
	{Name: InternalError, GoIdent: "InternalError", Kind: PortDefect, Description: "Each request fails with an `INTERNAL` error, as a defect in a handler would"},
	{Name: ErrorAtSizeLimit, GoIdent: "ErrorAtSizeLimit", Kind: PortDefect, Description: "Each request fails with an error whose message and metadata have exactly the largest size"},
	{Name: ErrorOverSizeLimit, GoIdent: "ErrorOverSizeLimit", Kind: PortDefect, Description: "Each request fails with an error whose message and metadata have one byte more than the largest size"},
	{Name: LeaderTimeGoesBack, GoIdent: "LeaderTimeGoesBack", Kind: PortDefect, Description: "The leader time goes back with the clock under the leader"},
	{Name: Uuidv7GoesBack, GoIdent: "Uuidv7GoesBack", Kind: PortDefect, Description: "The UUIDs of uuidv7() take the millisecond of the clock under the leader and a random counter, so they go back with that clock"},
	{Name: NowGoesBack, GoIdent: "NowGoesBack", Kind: PortDefect, Description: "NOW() takes the time of the clock of the operating system, as the server reads it, when its statement starts, in place of the transaction time, so it goes back with that clock"},
	{Name: CommitWithoutFsync, GoIdent: "CommitWithoutFsync", Kind: PortDefect, Description: "The WAL commits each group after the write of its frame, without the sync of the segment"},
	{Name: IgnoreFailedFsync, GoIdent: "IgnoreFailedFsync", Kind: PortDefect, Description: "The WAL ignores a failed sync of the segment, and commits the group"},
	{Name: HaltWritesStopping, GoIdent: "HaltWritesStopping", Kind: PortDefect, Description: "A stop of the process by itself writes the line of `server_stopping` before the line of its case, as a stop that SIGTERM asks for does"},
	{Name: CommitlogDropsSecondShard, GoIdent: "CommitlogDropsSecondShard", Kind: PortDefect, Description: "The CommitLog omits the entries of the second shard from a multi-shard group frame when it writes the frame, and still reports them as committed"},
	{Name: AlterTableRewritesRows, GoIdent: "AlterTableRewritesRows", Kind: PortDefect, Description: "The sync of an immediate `ALTER TABLE` of a standard table to a Data Shard writes each row of the table again in the entry of the sync, as a change that rewrote the existing rows would"},
	{Name: WrongTableValue, GoIdent: "WrongTableValue", Kind: PortDefect, Description: "The State Machine writes each value of a table change with one more byte at its end"},
	{Name: WrongStreamEvent, GoIdent: "WrongStreamEvent", Kind: PortDefect, Description: "The State Machine writes each event with one more byte at its end"},
	{Name: EventsWithoutTableChanges, GoIdent: "EventsWithoutTableChanges", Kind: PortDefect, Description: "The State Machine writes only the events of an entry that has an event, and drops its table changes"},
	{Name: SnapshotKeepsStaleState, GoIdent: "SnapshotKeepsStaleState", Kind: PortDefect, Description: "The State Machine keeps the leader time and the catalog version from before an installed snapshot"},
	{Name: NodeKeepsStaleStateOnSnapshot, GoIdent: "NodeKeepsStaleStateOnSnapshot", Kind: PortDefect, Description: "The node keeps the history of the writes of the SHARED tables and the catalog changes of its catalog sync from before a snapshot that a shard installed"},
	{Name: CommitWithoutConflictCheck, GoIdent: "CommitWithoutConflictCheck", Kind: PortDefect, Description: "The leader checks no conflict on the rows that a transaction read, and commits it also when a transaction that committed after its snapshot wrote a row that it read"},
	{Name: UsedColumnPartKept, GoIdent: "UsedColumnPartKept", Kind: PortDefect, Description: "A change of the `DEFAULT`, of the expression of a generated column, or of the type of a column that a statement of a transaction used is no conflict at the commit of the transaction, which builds its writes again with the new definition"},
	{Name: StatementRecordsFirstTableOnly, GoIdent: "StatementRecordsFirstTableOnly", Kind: PortDefect, Description: "A statement records the reads of the rows of only the first table whose rows it reads, so a write to the rows of a later table of a join, a subquery, WITH, UNION, or INSERT ... SELECT does not conflict with its transaction"},
	{Name: SnapshotMissesLastCommit, GoIdent: "SnapshotMissesLastCommit", Kind: PortDefect, Description: "A transaction that does not run alone, or a query, can read the view of the state that the leader took for the snapshot before it, and so miss the last commit"},
	{Name: NullInNotNullColumn, GoIdent: "NullInNotNullColumn", Kind: PortDefect, Description: "A statement writes a row with `NULL` in a column that does not allow `NULL`, and does not fail with `NOT_NULL_VIOLATION`"},
	{Name: EntryKeptOnUpdate, GoIdent: "EntryKeptOnUpdate", Kind: PortDefect, Description: "An `UPDATE` that changes the values of the columns of an index, of a unique constraint, or of the key of a link keeps the entry of the old values of the row, so the index has an entry of no row"},
	{Name: StatementIgnoresTenant, GoIdent: "StatementIgnoresTenant", Kind: PortDefect, Description: "The tables of a statement of a transaction with a tenant ID do not get the tenant ID, so the statement reads, changes, and removes the rows of every tenant of a table with a tenant column"},
	{Name: PlanCacheCrossesTenants, GoIdent: "PlanCacheCrossesTenants", Kind: PortDefect, Description: "A statement whose bound plan the cache of plans gives runs in the tenant of the request that filled the entry, so a request of another tenant of the same tenant type reads and writes the rows and the events of that tenant"},
	{Name: PurgeKeepsLaterTables, GoIdent: "PurgeKeepsLaterTables", Kind: PortDefect, Description: "`PURGE TENANT` removes the rows of the tenant only from the first table with a tenant column, and keeps its rows in the other tables"},
	{Name: IdempotencyRecordIgnored, GoIdent: "IdempotencyRecordIgnored", Kind: PortDefect, Description: "The leader reads no record of an idempotency key, so a request whose key has a valid record runs again, and does not get the first response"},
	{Name: FlushDropsAnItem, GoIdent: "FlushDropsAnItem", Kind: PortDefect, Description: "The flush of a memtable of the storage engine leaves out the first item that it would write, and still writes the applied record of the memtable"},
	{Name: SnapshotReadsLaterBatches, GoIdent: "SnapshotReadsLaterBatches", Kind: PortDefect, Description: "A snapshot of the storage engine reads the batches that a Write added to its memtables after the snapshot"},
	{Name: MergeKeepsOlderItem, GoIdent: "MergeKeepsOlderItem", Kind: PortDefect, Description: "A merge of the storage engine keeps the item of the oldest source of a key, in place of the item of the newest source"},
	{Name: SlicePastItsFile, GoIdent: "SlicePastItsFile", Kind: PortDefect, Description: "Each data file that a step of the storage engine writes gets a slice that reaches one key past the largest key of the file"},
	{Name: KeyRangeMissesKey, GoIdent: "KeyRangeMissesKey", Kind: PortDefect, Description: "Each data file with at least two keys that a step of the storage engine writes omits its smallest key from KeyRanges"},
	{Name: FilesStayAfterTheirState, GoIdent: "FilesStayAfterTheirState", Kind: PortDefect, Description: "The storage engine does not remove a data file or a value file when no state keeps it"},
	{Name: ReadSkipsChecksums, GoIdent: "ReadSkipsChecksums", Kind: PortDefect, Description: "A read of a block of a data file of the storage engine does not check the checksum of the block"},
	{Name: RefToMissingValueFile, GoIdent: "RefToMissingValueFile", Kind: PortDefect, Description: "Each value reference that a step of the storage engine writes names a value file that the state does not hold"},
	{Name: FlushRecordsNoDeletionTime, GoIdent: "FlushRecordsNoDeletionTime", Kind: PortDefect, Description: "The flush of a memtable of the storage engine records no time of a range deletion on a data file that the range deletion holds in part"},
	{Name: DiskKeepsNoFailure, GoIdent: "DiskKeepsNoFailure", Kind: PortDefect, Description: "The storage engine goes on after a failed write, sync, rename, or remove of its disk, as if the operation did not fail"},
	{Name: BoundOfRawBytes, GoIdent: "BoundOfRawBytes", Kind: PortDefect, Description: "The bound of the bytes that a step of the storage engine writes counts only the raw bytes of its input, with no overhead of an item or of a file"},
	{Name: RouteTenantToWrongShard, GoIdent: "RouteTenantToWrongShard", Kind: PortDefect, Description: "A request with a tenant ID routes to a different Data Shard than the ShardMap assigns to that tenant"},
	{Name: IgnoreMinCatalogVersion, GoIdent: "IgnoreMinCatalogVersion", Kind: PortDefect, Description: "A Data Shard request skips catching up its local catalog to Meta before opening its snapshot"},
	{Name: StreamSeqNotMonotonic, GoIdent: "StreamSeqNotMonotonic", Kind: PortDefect, Description: "Each event after the first that the Adjudicator adds to a stream on a shard gets the sequence number of the event before it, so a stream reuses its sequence numbers"},
	{Name: StreamIgnoresMaxSize, GoIdent: "StreamIgnoresMaxSize", Kind: PortDefect, Description: "The Adjudicator adds each event of `EMIT` without the checks of `max_size` and `max_size_per_tenant`, so a stream keeps more bytes than its limits"},
	{Name: StreamIgnoresTenant, GoIdent: "StreamIgnoresTenant", Kind: PortDefect, Description: "An event of a transaction with a tenant ID gets no tenant, and a read of a stream with a tenant ID reads the events of every tenant of its shard"},
	{Name: PurgeKeepsStreamEvents, GoIdent: "PurgeKeepsStreamEvents", Kind: PortDefect, Description: "`PURGE TENANT` keeps the events of the tenant in each stream"},
	{Name: StreamVisibleEarly, GoIdent: "StreamVisibleEarly", Kind: PortDefect, Description: "The Adjudicator makes each scheduled event of a stream visible when it decides a request that references the stream, also before its `visible_at`"},
	{Name: CancelMakesEventVisible, GoIdent: "CancelMakesEventVisible", Kind: PortDefect, Description: "`CANCEL` makes the scheduled event visible, in place of deleting it"},
	{Name: CancelAfterVisible, GoIdent: "CancelAfterVisible", Kind: PortDefect, Description: "`CANCEL` succeeds and changes nothing when its receipt names no scheduled event, as after the event became visible"},
	{Name: StreamNameNotHeld, GoIdent: "StreamNameNotHeld", Kind: PortDefect, Description: "A scheduled event with `NAMED` does not hold its name, so a second `EMIT` with the name in the same stream and tenant schedules a second event"},
	{Name: StreamKeepsPurgedTail, GoIdent: "StreamKeepsPurgedTail", Kind: PortDefect, Description: "The Stream Store does not rotate the tail segment after its range-delete uptime deadline, so range-deleted events remain in the appendable tail segment"},
	{Name: WalSegmentStarted, GoIdent: "WalSegmentStarted", Kind: PortScene, Description: "The WAL starts a new segment, because the last segment reached the segment size"},
	{Name: StreamSegmentStarted, GoIdent: "StreamSegmentStarted", Kind: PortScene, Description: "The Stream Store starts a new segment of a stream, because the next event does not fit in the last segment"},
	{Name: StreamSegmentCompacted, GoIdent: "StreamSegmentCompacted", Kind: PortScene, Description: "The Stream Store rewrites a segment of a stream without its deleted events, because fewer than half of its events are live"},
	{Name: StreamSegmentErased, GoIdent: "StreamSegmentErased", Kind: PortScene, Description: "The Stream Store rewrites a segment of a stream without its range-deleted events after its erasure uptime deadline"},
	{Name: StreamSegmentStamped, GoIdent: "StreamSegmentStamped", Kind: PortScene, Description: "A segment of the Stream Store receives its first range-delete erasure uptime stamp"},
	{Name: StreamFullRejected, GoIdent: "StreamFullRejected", Kind: PortScene, Description: "The Adjudicator rejects an event of `EMIT` with `BUFFER_FULL`, because the Stream or the Queue on the shard has no room for it within `max_size`"},
	{Name: StreamDropOldest, GoIdent: "StreamDropOldest", Kind: PortScene, Description: "The Adjudicator commits an entry that deletes the oldest events of a stream with `on_full = 'DROP_OLDEST'`, to make room for an event within `max_size` or `max_size_per_tenant`"},
	{Name: StreamMaxAgeExpired, GoIdent: "StreamMaxAgeExpired", Kind: PortScene, Description: "The Adjudicator commits an entry that deletes the events of a stream that have been visible for `max_age` or longer"},
	{Name: StreamTenantQuotaRejected, GoIdent: "StreamTenantQuotaRejected", Kind: PortScene, Description: "The Adjudicator rejects an event of `EMIT` with `TENANT_QUOTA_EXCEEDED`, because the tenant has no room for it within `max_size_per_tenant`"},
	{Name: MemtableFlushed, GoIdent: "MemtableFlushed", Kind: PortScene, Description: "The KV Store flushes a memtable that became full, while no flush that the State Machine asked for runs"},
	{Name: CheckpointWritten, GoIdent: "CheckpointWritten", Kind: PortScene, Description: "The State Machine makes a checkpoint: a flush of the KV Store, which syncs the Stream Store first"},
	{Name: BatchSerialized, GoIdent: "BatchSerialized", Kind: PortScene, Description: "The leader runs a batch alone, because the batch conflicted in each of its runs at the same time as the other batches, and its last run was short"},
	{Name: BatchRetried, GoIdent: "BatchRetried", Kind: PortScene, Description: "The leader runs a batch again at the same time as the other batches, because its run before conflicted"},
	{Name: DeletedRangeMergeWithOlderSnapshot, GoIdent: "DeletedRangeMergeWithOlderSnapshot", Kind: PortScene, Description: "The storage engine merges or rewrites a data file that a range deletion holds in part, while a snapshot of a state before that range deletion is open"},
	{Name: ReadReturnedAfterFailure, GoIdent: "ReadReturnedAfterFailure", Kind: PortScene, Description: "A read of the storage engine that started before the storage engine broke returns after the break"},
	{Name: OutboxUpkeepQuiet, GoIdent: "OutboxUpkeepQuiet", Kind: PortScene, Description: "The upkeep of the outboxes of the node ends a pass that retired no record of an event of `EMIT ASYNC INTO`, met no error and no wake, and leaves no work before a later time of the clock"},
	{Name: AlterRowsBuiltAgain, GoIdent: "AlterRowsBuiltAgain", Kind: PortScene, Description: "The leader builds the writes of the rows of a transaction again with a catalog in which an `ALTER TABLE` that committed after the snapshot of the transaction changed the definition of a table that the transaction wrote"},
	{Name: AckAfterExpiry, GoIdent: "AckAfterExpiry", Kind: PortDefect, Description: "A settlement of a delivery whose `ack_wait` passed still takes effect, so a stale receipt settles an event that waits for a redelivery"},
	{Name: CapBlocksRedelivery, GoIdent: "CapBlocksRedelivery", Kind: PortDefect, Description: "The delivery of an event that waits for a redelivery or is deferred waits while its tenant is at `max_inflight_per_tenant`, as a first delivery does, so the deliveries stop when every place of the tenant waits for a redelivery"},
	{Name: ConsumerDropsExpiredDelivery, GoIdent: "ConsumerDropsExpiredDelivery", Kind: PortDefect, Description: "A delivery whose `ack_wait` passed ends as an `ACK` ends it, so its event leaves the Consumer with no `ACK` and is not delivered again"},
	{Name: ConsumerRedeliversAckedEvent, GoIdent: "ConsumerRedeliversAckedEvent", Kind: PortDefect, Description: "An `ACK` makes its event wait for a redelivery that is due at once, as a `NAK` with a `DELAY` of 0 does, so the Consumer delivers an acknowledged event again"},
	{Name: ConsumerDeliversOutOfOrder, GoIdent: "ConsumerDeliversOutOfOrder", Kind: PortDefect, Description: "A first delivery of an event of a tenant takes the newest event that it can take among the events that one read of the scan of the tenant holds, in place of the oldest"},
	{Name: ConsumerIgnoresOrderingKey, GoIdent: "ConsumerIgnoresOrderingKey", Kind: PortDefect, Description: "A first delivery takes an event whose ordering key an event in process holds"},
	{Name: ConsumerIgnoresMaxInflight, GoIdent: "ConsumerIgnoresMaxInflight", Kind: PortDefect, Description: "A first delivery of an event of a tenant does not check `max_inflight_per_tenant`"},
	{Name: ConsumerStarvesOtherTenants, GoIdent: "ConsumerStarvesOtherTenants", Kind: PortDefect, Description: "A decision of the deliveries goes on with the tenant that it delivered to while the tenant can take a delivery, in place of the next tenant"},
	{Name: ConsumerIgnoresDlqMaxSize, GoIdent: "ConsumerIgnoresDlqMaxSize", Kind: PortDefect, Description: "The DLQ of a Consumer deletes no event for its `dead_letter_max_size`"},
	{Name: PurgeKeepsConsumerState, GoIdent: "PurgeKeepsConsumerState", Kind: PortDefect, Description: "`PURGE TENANT` keeps the state of each Consumer for the tenant: its events that wait, its events in process, and its DLQ"},
	{Name: StreamReadSkipsChecksums, GoIdent: "StreamReadSkipsChecksums", Kind: PortDefect, Description: "A read of a record of a segment of the Stream Store does not check the checksum of the record"},
	{Name: SyncFromDiffSkipsDroppedSpans, GoIdent: "SyncFromDiffSkipsDroppedSpans", Kind: PortDefect, Description: "A diff-based catalog sync omits the range deletions and drop mutations for dropped or changed tables, streams, and consumers"},
	{Name: ConsumerColdStartIgnoresInflight, GoIdent: "ConsumerColdStartIgnoresInflight", Kind: PortDefect, Description: "The pass of the transitions of the Consumers skips expiring in-flight deliveries of a Consumer whose state has not been loaded after a restart"},
	{Name: SeekAcceptsStaleReceipt, GoIdent: "SeekAcceptsStaleReceipt", Kind: PortDefect, Description: "`SEEK CONSUMER` keeps the events in process of its tenant and the epoch that their receipts name, so a settlement of a receipt from before the `SEEK` still takes effect"},
	{Name: SeekRequeuesDlqEvents, GoIdent: "SeekRequeuesDlqEvents", Kind: PortDefect, Description: "`SEEK CONSUMER` gives the events in the DLQ of the Consumer again, as it gives the other events of the Stream, so they wait for a delivery with no `REDRIVE`"},
	{Name: RedriveKeepsRedriveCount, GoIdent: "RedriveKeepsRedriveCount", Kind: PortDefect, Description: "`REDRIVE` moves an event back from the DLQ with the `redrive_count` that it had in the DLQ, so the count misses the `REDRIVE`"},
	{Name: ConsumerDeliversWhilePaused, GoIdent: "ConsumerDeliversWhilePaused", Kind: PortDefect, Description: "A decision of the deliveries of a paused Consumer or Queue delivers its events as if it were not paused"},
	{Name: ScheduleFiresBeforeScheduledAt, GoIdent: "ScheduleFiresBeforeScheduledAt", Kind: PortDefect, Description: "The automatic firing of a Schedule with no scheduled time that passed adds a tick for the next scheduled time, before it comes"},
	{Name: ScheduleReplaysLastScheduledAt, GoIdent: "ScheduleReplaysLastScheduledAt", Kind: PortDefect, Description: "The automatic firing of a Schedule that adds a tick does not move the last scheduled time that it counted, so the next firing adds a tick for the same scheduled time again"},
	{Name: ScheduleFiresOverdueBacklog, GoIdent: "ScheduleFiresOverdueBacklog", Kind: PortDefect, Description: "The automatic firing of a Schedule adds a tick for each scheduled time that passed, in place of one tick for the latest and the others counted as `'MISSED'`"},
	{Name: ScheduleSkipsWhenBufferFull, GoIdent: "ScheduleSkipsWhenBufferFull", Kind: PortDefect, Description: "The automatic firing of a Schedule whose ticks that are not settled leave no room counts the scheduled times as `'MISSED'`, in place of waiting with `blocked_reason = 'BUFFER_FULL'`"},
	{Name: ScheduleFiresPastTicksOnResume, GoIdent: "ScheduleFiresPastTicksOnResume", Kind: PortDefect, Description: "`RESUME SCHEDULE` keeps the anchor from before the pause, so the automatic firing counts the scheduled times that passed while the Schedule was paused"},
	{Name: ScheduleFiresWhilePaused, GoIdent: "ScheduleFiresWhilePaused", Kind: PortDefect, Description: "The automatic firing of a paused Schedule adds ticks as if it were not paused"},
	{Name: ScheduleFiresWhileStillRunning, GoIdent: "ScheduleFiresWhileStillRunning", Kind: PortDefect, Description: "The automatic firing of a Schedule adds a tick while the tick of its last firing is not settled, in place of counting the scheduled time as `'STILL_RUNNING'`"},
	{Name: ScheduleRedriveOrManualBlocksStillRunning, GoIdent: "ScheduleRedriveOrManualBlocksStillRunning", Kind: PortDefect, Description: "A tick of `TRIGGER SCHEDULE` or of `REDRIVE` becomes the last tick of the automatic firing, so the next scheduled time is counted as `'STILL_RUNNING'` while that tick is not settled"},
	{Name: OutboxSkipsInboxDedup, GoIdent: "OutboxSkipsInboxDedup", Kind: PortDefect, Description: "A delivery of `EMIT ASYNC INTO` does not read the records of the events that the receiver stored and has not retired, so it stores an event that the receiver stored before again"},
	{Name: OutboxReordersGroupEvents, GoIdent: "OutboxReordersGroupEvents", Kind: PortDefect, Description: "A delivery of `EMIT ASYNC INTO` sends the events that it reads of a group in the reverse order of the group"},
	{Name: OutboxSkipsHlcAdvance, GoIdent: "OutboxSkipsHlcAdvance", Kind: PortDefect, Description: "A delivery of `EMIT ASYNC INTO` does not ask for a commit time after the commit times of its events, and the receiver stores events whose commit time is not before the time of the store"},
	{Name: OutboxDeliversWhilePaused, GoIdent: "OutboxDeliversWhilePaused", Kind: PortDefect, Description: "A delivery of `EMIT ASYNC INTO` stores its events while `PAUSE OUTBOX` pauses the delivery"},
	{Name: OutboxDeliversToFencedTenant, GoIdent: "OutboxDeliversToFencedTenant", Kind: PortDefect, Description: "A delivery of `EMIT ASYNC INTO` stores its events for a receiver that is fenced"},
	{Name: PurgeKeepsOutboxOrDedup, GoIdent: "PurgeKeepsOutboxOrDedup", Kind: PortDefect, Description: "`PURGE TENANT` keeps the records of the events of `EMIT ASYNC INTO` that the tenant stored as a receiver: its keys of `inbox_dedup` and of `retired_dedup`"},
	{Name: KVRewriteKeepsShadowedItem, GoIdent: "KVRewriteKeepsShadowedItem", Kind: PortDefect, Description: "The rewrite of a data file of the storage engine keeps a value or a value reference that a newer place of the state shadows"},
	{Name: CpartSealDropsARow, GoIdent: "CpartSealDropsARow", Kind: PortDefect, Description: "A seal of the Columnar Store leaves the first row of each tenant out of its `.cpart` file, and still raises the sealed watermark over it"},
	{Name: CpartSkipMarkOnWrite, GoIdent: "CpartSkipMarkOnWrite", Kind: PortDefect, Description: "A write of a row that a `.cpart` file holds sets no mark, so a read of the projection gives the stale copy of the row"},
	{Name: CpartNonDeterministicBytes, GoIdent: "CpartNonDeterministicBytes", Kind: PortDefect, Description: "A seal of the Columnar Store writes a value that depends on the node into its `.cpart` file, so two replicas that seal the same rows write different bytes"},
	{Name: CpartReadSkipsChecksums, GoIdent: "CpartReadSkipsChecksums", Kind: PortDefect, Description: "A rewrite of the Columnar Store that reads a `.cpart` file whose checksum does not match retires the file, and does not stop the process"},
	{Name: CpartUnlinkedWhilePinned, GoIdent: "CpartUnlinkedWhilePinned", Kind: PortDefect, Description: "A view of the state does not hold the `.cpart` files of its state, so a step or a drop removes a file that the view reads"},
	{Name: AuthSkipsLinkSelect, GoIdent: "AuthSkipsLinkSelect", Kind: PortDefect, Description: "Binding a `LINK` traversal skips recording `SELECT` on the target table"},
	{Name: AuthReplaySkipsPrivilege, GoIdent: "AuthReplaySkipsPrivilege", Kind: PortDefect, Description: "Idempotency replay skips checking persisted required privileges against the caller"},
	{Name: SysviewIgnoresScope, GoIdent: "SysviewIgnoresScope", Kind: PortDefect, Description: "Authorizing a `CROSS TENANT` system view skips the unbound-scope and `monitor`/`admin` checks"},
	{Name: JWTIgnoresTenantScope, GoIdent: "JWTIgnoresTenantScope", Kind: PortDefect, Description: "A tenant-bound principal accepts a named foreign tenant while still rejecting an omitted tenant"},
	{Name: JWKSClearsCacheOnFailure, GoIdent: "JWKSClearsCacheOnFailure", Kind: PortDefect, Description: "A failed JWKS refresh clears the issuer's previously cached key set"},
	{Name: BackgroundPausedIgnored, GoIdent: "BackgroundPausedIgnored", Kind: PortDefect, Description: "Autonomous background operations and transitions proceed while `background_paused` is true"},
	{Name: BackupSkipsWALFrame, GoIdent: "BackupSkipsWALFrame", Kind: PortDefect, Description: "Backup WAL shipping omits one interior frame when a shard batch holds at least three consecutive frames"},
	{Name: BackupReleasesWithoutProof, GoIdent: "BackupReleasesWithoutProof", Kind: PortDefect, Description: "Backup WAL shipping releases local WAL via MarkShipped right after a commit is made, without waiting for a Look begun after it to prove the commit"},
	{Name: RestoreSkipsRefLSN, GoIdent: "RestoreSkipsRefLSN", Kind: PortDefect, Description: "Backup restore truncates Global Shard replay before maxRefLSN and skips the ref_lsn floor checks"},
	{Name: CompletedSkipsUnderDiskFull, GoIdent: "CompletedSkipsUnderDiskFull", Kind: PortDefect, Description: "Skips writing completed_event records while free disk space is below disk_write_stop_bytes"},
	{Name: CompletedWrongSizeBytes, GoIdent: "CompletedWrongSizeBytes", Kind: PortDefect, Description: "Overcounts each completed_event record byte size in shard and tenant metadata by one byte"},
	{Name: CausedByDropsFirstSettlement, GoIdent: "CausedByDropsFirstSettlement", Kind: PortDefect, Description: "Drops the first causal settlement event ID from transaction-scoped caused_by lists"},
	{Name: KillQueryReportsChangedAfterCommit, GoIdent: "KillQueryReportsChangedAfterCommit", Kind: PortDefect, Description: "Reports Changed true from KILL QUERY when a racing commit finishes with OutcomeCommitted"},
	{Name: TenantStatsRevivesAfterPurge, GoIdent: "TenantStatsRevivesAfterPurge", Kind: PortDefect, Description: "Skips recording a PURGE TENANT range delete in tenant_stats so pre-purge pending deltas flush back after purge"},
	{Name: DefectWatchSkipsMinWatermarkCatchUp, GoIdent: "DefectWatchSkipsMinWatermarkCatchUp", Kind: PortDefect, Description: "Skips waiting for min_watermark LSN, RefLSN, and CatalogVersion in enforceWatermark so reads can observe stale unapplied state"},
	{Name: DefectWatchDropsGapCheck, GoIdent: "DefectWatchDropsGapCheck", Kind: PortDefect, Description: "Skips the (W_base, W_reg] CommitHistory and RefCommitHistory gap check before emitting WATCH_STATE_WATCHING"},
	{Name: DefectWatchIgnoresCatalogNameKey, GoIdent: "DefectWatchIgnoresCatalogNameKey", Kind: PortDefect, Description: "Omits recording catalog name (0x09) and descriptor (0x08) refs in watchscan.RecordCatalogRefs so DROP+recreate and RENAME changes go undetected by Watch"},
	{Name: DefectWatchLeaksUnappliedAppend, GoIdent: "DefectWatchLeaksUnappliedAppend", Kind: PortDefect, Description: "Inspects the unapplied pending lane inside CommitHistory.CheckWatch so uncommitted or unapplied appends trigger WATCH_STATE_CHANGED"},
	{Name: DefectWatchSwallowsHistoryTrimmed, GoIdent: "DefectWatchSwallowsHistoryTrimmed", Kind: PortDefect, Description: "Treats WatchHistoryTrimmed from CommitHistory or RefCommitHistory as clean instead of retrying or emitting WATCH_STATE_CHANGED"},
	{Name: DefectWatchSkipsPreSendAuthRecheck, GoIdent: "DefectWatchSkipsPreSendAuthRecheck", Kind: PortDefect, Description: "Skips Watch stream auth registration and pre-send live auth rechecks so WATCH_STATE_CHANGED can be delivered after REVOKE or token revocation"},
	{Name: DefectWatchIgnoresFenceApply, GoIdent: "DefectWatchIgnoresFenceApply", Kind: PortDefect, Description: "Skips post-apply tenant fence eviction in watchreg and pre-send fence admission rechecks in Watch so fenced Watches remain open"},
	{Name: DefectWatchPinsPhase1Snapshot, GoIdent: "DefectWatchPinsPhase1Snapshot", Kind: PortDefect, Description: "Retains the Phase 1 storage snapshot handle and slotgate.KindQuery slot across Phase 2 until Watch exits"},
	{Name: DefectJobPromotesPublicBeforeBackfill, GoIdent: "DefectJobPromotesPublicBeforeBackfill", Kind: PortDefect, Description: "Skips waiting for shard backfill progress completion before promoting an online DDL job to StagePublic"},
	{Name: DefectJobBackfillConflictsWithReads, GoIdent: "DefectJobBackfillConflictsWithReads", Kind: PortDefect, Description: "Leaves backfill row rewrites in req.Writes instead of req.BackfillWrites so concurrent interactive readers receive TX_CONFLICT"},
	{Name: DefectJobChunkIgnoresStopFence, GoIdent: "DefectJobChunkIgnoresStopFence", Kind: PortDefect, Description: "Skips PendingDDL pause and stop_seq fence checks when discovering and executing online DDL backfill chunks"},
	{Name: DefectJobRunsWhileBackgroundPaused, GoIdent: "DefectJobRunsWhileBackgroundPaused", Kind: PortDefect, Description: "Skips ControlState.BackgroundPaused quiescence guards in the DDL job stage driver and backfill chunk workers"},
	{Name: DefectDMLChunkDropLastRow, GoIdent: "DefectDMLChunkDropLastRow", Kind: PortDefect, Description: "Drops the last matching row in a DML job chunk while still advancing the chunk cursor past it"},
	{Name: DefectDMLChunkSkipCursorAdvance, GoIdent: "DefectDMLChunkSkipCursorAdvance", Kind: PortDefect, Description: "Commits a DML job chunk without advancing the stored row cursor past the processed range"},
	{Name: DefectDMLChunkCrossTenantBleed, GoIdent: "DefectDMLChunkCrossTenantBleed", Kind: PortDefect, Description: "Allows a DML job chunk to mutate rows belonging to more than one tenant in a single commit"},
	{Name: DefectDropCascadeSkipPausedDMLKill, GoIdent: "DefectDropCascadeSkipPausedDMLKill", Kind: PortDefect, Description: "Skips killing paused active DML jobs when DROP TABLE CASCADE commits"},
	{Name: DefectTableTTLExpireBeforeDeadline, GoIdent: "DefectTableTTLExpireBeforeDeadline", Kind: PortDefect, Description: "Expires rows or columns via table TTL before their evaluated deadline reaches leader time"},
	{Name: DefectTableTTLSkipFenceCheck, GoIdent: "DefectTableTTLSkipFenceCheck", Kind: PortDefect, Description: "Runs table TTL expiration commits for a fenced tenant without waiting for unfence"},
	{Name: DefectTableTTLIgnoreBackgroundPaused, GoIdent: "DefectTableTTLIgnoreBackgroundPaused", Kind: PortDefect, Description: "Runs table TTL expiration commits while background_paused is true"},
	{Name: DefectHistoryDropSkipsLimited, GoIdent: "DefectHistoryDropSkipsLimited", Kind: PortDefect, Description: "Drops applied and pending CommitHistory segments by age or node cap without raising limited"},
	{Name: CpartSealed, GoIdent: "CpartSealed", Kind: PortScene, Description: "A seal of the Columnar Store installs its `.cpart` files and raises the sealed watermark"},
	{Name: CpartRewritten, GoIdent: "CpartRewritten", Kind: PortScene, Description: "A rewrite of the Columnar Store replaces a `.cpart` file with the files of its rows that are still live"},
	{Name: CpartSingleTenantUnlinked, GoIdent: "CpartSingleTenantUnlinked", Kind: PortScene, Description: "A purge or a truncate of a tenant retires a `.cpart` file that holds only rows of the tenant, with no rewrite"},
	{Name: CpartStepWithOpenView, GoIdent: "CpartStepWithOpenView", Kind: PortScene, Description: "A step of the Columnar Store retires a `.cpart` file while a view of the state is open"},
	{Name: KVOldVersionRewritten, GoIdent: "KVOldVersionRewritten", Kind: PortScene, Description: "The storage engine rewrites a data file or a value file because its verification time reached the age to rewrite old versions"},
	{Name: BitmapOrderCandidatesSmall, GoIdent: "BitmapOrderCandidatesSmall", Kind: PortScene, Description: "A scan in the order of bitmap indexes takes CandidateTopK because WHERE narrows the candidates to SmallCandidateLimit row IDs or fewer"},
	{Name: BitmapOrderCandidatesSparse, GoIdent: "BitmapOrderCandidatesSparse", Kind: PortScene, Description: "A scan in the order of bitmap indexes takes CandidateTopK because the candidates of WHERE are fewer than one in SparseOrderDenom of the row IDs that the tenant used"},
	{Name: BitmapOrderGroupSort, GoIdent: "BitmapOrderGroupSort", Kind: PortScene, Description: "A scan in the order of one bitmap index orders the rows of one value by their primary keys from row_id_map"},
	{Name: BitmapOrderGroupPkWalk, GoIdent: "BitmapOrderGroupPkWalk", Kind: PortScene, Description: "A scan in the order of one bitmap index orders the rows of one value, more than SmallCandidateLimit, by a walk of table_row in the order of the primary key"},
	{Name: BitmapOrderGroupPkTopk, GoIdent: "BitmapOrderGroupPkTopk", Kind: PortScene, Description: "A scan in pages in the order of one bitmap index on a column of the primary key after its first column orders the rows of one value, more than SmallCandidateLimit, by CandidateTopK on the primary key"},
	{Name: BitmapOrderGroupTopk, GoIdent: "BitmapOrderGroupTopk", Kind: PortScene, Description: "A scan in the order of two or more bitmap indexes orders the rows of one value of the first index by CandidateTopK"},
	{Name: BitmapOrderCpartGroupRead, GoIdent: "BitmapOrderCpartGroupRead", Kind: PortScene, Description: "CandidateTopK reads the values of the ORDER BY columns of a Row Group of a `.cpart` file"},
	{Name: BitmapOrderCpartGroupSkipped, GoIdent: "BitmapOrderCpartGroupSkipped", Kind: PortScene, Description: "CandidateTopK skips a Row Group of a `.cpart` file that holds no candidate"},
	{Name: BitmapOrderCpartGroupPruned, GoIdent: "BitmapOrderCpartGroupPruned", Kind: PortScene, Description: "CandidateTopK skips a Row Group of a `.cpart` file whose ZoneMap shows that no row comes before the boundary or the worst candidate of a full heap"},
	{Name: BitmapOrderStreamPivot, GoIdent: "BitmapOrderStreamPivot", Kind: PortScene, Description: "a walk of the 0x00 entries of the first ORDER BY column over the candidates of WHERE pivots to CandidateTopK over the rest of the candidates after OrderStreamProbeLimit entries"},
	{Name: DiskFullRejected, GoIdent: "DiskFullRejected", Kind: PortScene, Description: "Client-facing DISK_FULL admission or the Adjudicator rejects a write with DISK_FULL because free disk space is below disk_write_stop_bytes"},
	{Name: DiskFullResumed, GoIdent: "DiskFullResumed", Kind: PortScene, Description: "The disk space monitor leaves DISK_FULL after free disk space returns to at least disk_write_stop_bytes"},
	{Name: DiskFullReclaimAdmitted, GoIdent: "DiskFullReclaimAdmitted", Kind: PortScene, Description: "A reclaiming or exempt client write commits while free disk space is below disk_write_stop_bytes"},
	{Name: ScheduleBlockedDiskFull, GoIdent: "ScheduleBlockedDiskFull", Kind: PortScene, Description: "The Adjudicator records blocked_reason = 'DISK_FULL' on a due Schedule without firing or skipping ticks while DISK_FULL is active"},
	{Name: ScheduleSkipsWhenDiskFull, GoIdent: "ScheduleSkipsWhenDiskFull", Kind: PortDefect, Description: "The automatic firing of a Schedule while DISK_FULL is active counts scheduled times as 'MISSED' instead of waiting with blocked_reason = 'DISK_FULL'"},
	{Name: AuthStreamEvictedOnTokenChange, GoIdent: "AuthStreamEvictedOnTokenChange", Kind: PortScene, Description: "The session registry evicts an active authenticated stream because its credential failed live verification after a catalog change"},
	{Name: AuthStreamEvictedOnExpiry, GoIdent: "AuthStreamEvictedOnExpiry", Kind: PortScene, Description: "The session registry evicts an active authenticated stream because its credential expired"},
	{Name: AuthConsumeEvictedOnRevoke, GoIdent: "AuthConsumeEvictedOnRevoke", Kind: PortScene, Description: "The session registry evicts an active Consume stream because its live authorization recheck failed after a catalog change"},
	{Name: AuthCommitDeniedAfterRevoke, GoIdent: "AuthCommitDeniedAfterRevoke", Kind: PortScene, Description: "Live commit authorization denies a commit with PERMISSION_DENIED after privileges were revoked"},
	{Name: AuthReplayDenied, GoIdent: "AuthReplayDenied", Kind: PortScene, Description: "Idempotency replay authorization denies a recorded key with PERMISSION_DENIED"},
	{Name: AuthDropOutboxAudited, GoIdent: "AuthDropOutboxAudited", Kind: PortScene, Description: "DROP OUTBOX emits at least one audit log event for discarded events"},
	{Name: JWTVerifiedUnderJWKSFailure, GoIdent: "JWTVerifiedUnderJWKSFailure", Kind: PortScene, Description: "The JWKS manager serves a cached key set for an issuer whose last fetch failed"},
	{Name: JWTKeyRotatedOnUnknownKid, GoIdent: "JWTKeyRotatedOnUnknownKid", Kind: PortScene, Description: "An unknown-kid JWKS refresh returns a key set containing the requested kid"},
	{Name: JWTStreamEvictedOnIssuerChange, GoIdent: "JWTStreamEvictedOnIssuerChange", Kind: PortScene, Description: "The session registry evicts an active JWT stream because its issuer changed or was dropped"},
	{Name: JWTTenantBoundFenced, GoIdent: "JWTTenantBoundFenced", Kind: PortScene, Description: "A FENCE TENANT request from a tenant-bound JWT commits"},
	{Name: QueryKilled, GoIdent: "QueryKilled", Kind: PortScene, Description: "KILL QUERY terminated an in-flight query or transaction"},
	{Name: QuerySlotBypassed, GoIdent: "QuerySlotBypassed", Kind: PortScene, Description: "A query for a diagnostic system view bypassed slotgate.MaxInProgress while counted slots were full"},
	{Name: CompletedEventRecorded, GoIdent: "CompletedEventRecorded", Kind: PortScene, Description: "The Adjudicator writes or replaces a 0x26 completed_event record for a terminal delivery outcome"},
	{Name: CompletedEventEvictedSize, GoIdent: "CompletedEventEvictedSize", Kind: PortScene, Description: "The Adjudicator deletes an oldest 0x26 completed_event record because completed_max_size was exceeded"},
	{Name: CompletedEventEvictedAge, GoIdent: "CompletedEventEvictedAge", Kind: PortScene, Description: "The Adjudicator deletes an oldest 0x26 completed_event record because completed_max_age expired or was set to 0 seconds"},
	{Name: StatementStatsFlushed, GoIdent: "StatementStatsFlushed", Kind: PortScene, Description: "A shard flushed a chunk of statement_stats (0x07) deltas to the Journal"},
	{Name: StatementStatsOverflowOther, GoIdent: "StatementStatsOverflowOther", Kind: PortScene, Description: "A shard routed a statement_stats pair over the per-period 5,000-pair cap into the other row"},
	{Name: TenantStatsFlushed, GoIdent: "TenantStatsFlushed", Kind: PortScene, Description: "A shard flushed a chunk of tenant_stats (0x25) deltas to the Journal"},
	{Name: TenantStatsOverflowOther, GoIdent: "TenantStatsOverflowOther", Kind: PortScene, Description: "A shard routed a tenant over the per-period 5,000-tenant cap into the other row"},
	{Name: WatchShardApplied, GoIdent: "WatchShardApplied", Kind: PortScene, Description: "watchreg processed OnShardApplied for a data shard or Global Shard commit"},
	{Name: WatchRefApplied, GoIdent: "WatchRefApplied", Kind: PortScene, Description: "watchreg processed OnRefApplied for a SHARED RefKV commit"},
	{Name: WatchGapTriggered, GoIdent: "WatchGapTriggered", Kind: PortScene, Description: "evaluateWatchGap detected a change, catalog change, or history overflow in (W_base, W_reg]"},
	{Name: WatchHistoryTrimmed, GoIdent: "WatchHistoryTrimmed", Kind: PortScene, Description: "evaluateWatchGap observed WatchHistoryTrimmed from CommitHistory or RefCommitHistory"},
	{Name: WatchFenceEvicted, GoIdent: "WatchFenceEvicted", Kind: PortScene, Description: "watchreg evicted an active Watch after a post-apply tenant fence mutation invalidated its fence precondition"},
	{Name: KillWatchDiskFullAdmitted, GoIdent: "KillWatchDiskFullAdmitted", Kind: PortScene, Description: "KILL WATCH terminated an active Watch while free disk space was below disk_write_stop_bytes"},
	{Name: JobDDLCompleted, GoIdent: "JobDDLCompleted", Kind: PortScene, Description: "Meta finalized an online DDL job to StagePublic and committed JobStateSucceeded"},
	{Name: JobDDLAborted, GoIdent: "JobDDLAborted", Kind: PortScene, Description: "Meta aborted an online DDL job and committed JobStateFailed"},
	{Name: JobStopBarrierAcked, GoIdent: "JobStopBarrierAcked", Kind: PortScene, Description: "AwaitStopBarrier completed local chunk cancellation and catalog sync for a stop fence"},
	{Name: JobChunkBuiltAgain, GoIdent: "JobChunkBuiltAgain", Kind: PortScene, Description: "ExecuteDDLChunk observed commitrequest.BuildAgain while committing a backfill or validation chunk"},
	{Name: CommitHistoryPoolDropped, GoIdent: "CommitHistoryPoolDropped", Kind: PortScene, Description: "CommitHistory Pool dropped a segment to stay within the node-wide cap"},
	{Name: CommitHistoryAgeEmptied, GoIdent: "CommitHistoryAgeEmptied", Kind: PortScene, Description: "CommitHistory Pool Trim finished with no applied segment in any member of the pool"},
	{Name: DefectCellKeptOnShrink, GoIdent: "DefectCellKeptOnShrink", Kind: PortDefect, Description: "Omits deleting an external row_cell entry when an UPDATE shrinks or nulls a live column"},
	{Name: DefectCellKeptAfterDropColumn, GoIdent: "DefectCellKeptAfterDropColumn", Kind: PortDefect, Description: "Omits deleting an external row_cell entry of a dropped column on the next row write"},
	{Name: DefectCellComparedByLength, GoIdent: "DefectCellComparedByLength", Kind: PortDefect, Description: "Compares old and new external cell marks by encoded length only in changeWriter.cells, skipping the cell put when a replacement has the same length"},
	{Name: DefectCellLostByBuildAgain, GoIdent: "DefectCellLostByBuildAgain", Kind: PortDefect, Description: "Keeps the external mark in the rebuilt table_row entry during BuildAgain while omitting its buffered row_cell put"},
}

// retired holds the names that entries of the registry had before, and that
// no entry can take again. An old test would turn on the new entry with the
// meaning of the old one.
var retired = []string{
	"reclaim_hold",
	"alter_appends_built_again",
	"columnar_flush_drops_a_row",
	"columnar_view_reads_current_parts",
	"columnar_part_name_varies",
	"columnar_parts_stay_on_disk",
	"columnar_mempart_flushed",
	"columnar_step_with_older_snapshot",
	"columnar_purge_single_tenant_part",
	"columnar_purge_rewrite_mixed_part",
	"columnar_reverse_limit_stopped",
}
