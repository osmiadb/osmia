// Package check holds the checkers of the verification harness: functions of
// the record of a run (test/harness/history) that report the violations of
// the invariants. They run the statements of the load with the model of SQL
// (test/harness/sqlmodel), and read the committed entries and the layers
// with the byte formats, the catalog, and the access layer. They run no
// server: tools/archcheck keeps the package away from the node, the server,
// the Adjudicator, the binder, the planner, and the executor, and from
// test/harness, which runs the server and calls the checkers.
//
// The checkers are functions of the record of a run, so that a test can give
// each checker a record that breaks its invariant:
//
//   - CheckHistory checks TX-1 and TX-2 at the unit of an entry.
//   - CheckTransactions checks TX-1 and TX-2 at the unit of a transaction,
//     and TX-4, on the history of the requests to a server. It also checks
//     the writes of each committed batch against its statements, which run
//     on the state before its entry, with the rows of its reads and of its
//     RETURNING, and the order of the rows of each read with ORDER BY
//     (TX-3), the rows that each committed entry writes
//     (TX-5), the rows that a batch or a Query with a tenant reads and
//     writes (TN-1), and the rows that a read returns after a PURGE TENANT
//     (TN-2). A tenant is a tenant type and a tenant ID, so that the same ID
//     of two tenant types names two tenants (sqlmodel.TenantLayout.Ref). The rules of the
//     three modes of a request and of the primary key (staticRefusal) give
//     the requests that the server refuses before they run: their success
//     breaks TN-1 or TX-3. A Transaction with a tenant whose client sent a
//     batch that wrote only a GLOBAL table while it ran does not fail with
//     TX_CONFLICT (TX-3). It computes the values of every type and every expression
//     that the statements write and read, and the rows of the queries with
//     subqueries, WITH, UNION, LIMIT, GROUP BY, the aggregate
//     functions, DISTINCT, paths, and ARRAY(<query>), from the rules of the
//     types, of the expressions, and of the queries, and not with the code
//     of the server, so that a fault of that code is a violation. It runs
//     the rules of the tables on the writes: the generated columns, the
//     CHECK constraints, the unique constraints, and the links, and checks
//     the entries of the indexes and the counters of the AUTO_INCREMENT
//     columns that each committed entry writes (TX-2), and that a counter
//     gives no number twice. It runs the input rows of each INSERT, EMIT,
//     and INSERT INTO dead_letters() with ON ROW ERROR SKIP one at a time,
//     and checks the rows that the statement skips, with their reasons
//     and metadata, and the input row of each row of its RETURNING, against
//     the result (TX-3); a skipped row writes nothing, and its number of an
//     AUTO_INCREMENT column no row has. A replay of a key gives the
//     RowErrors of the first response (TX-6), and a batch with dry_run the
//     results of its statements on a state that it can have read (TX-4).
//     A request that failed with the error of an
//     expression or of a rule of the tables gives that error on a state that
//     it can read (TX-4). The values of NOW() and uuidv7(), which it cannot
//     compute, keep the order that their rules promise (TX-7 for NOW()). It
//     follows the events of the Streams through the committed entries: the
//     entry of a batch appends the events of its EMIT statements and its
//     EmitMutations with the rows of the batch (TX-2), the event IDs are
//     unique and the sequence numbers grow in the commit order (EV-1), a
//     Stream holds no more bytes than its limits (EV-9), and the events and
//     the reads of the Streams keep the rules of the tenants (TN-1, TN-2).
//     It follows the scheduled events through the scheduled index: no entry
//     makes an event visible before its visible_at, and no read returns an
//     event before an entry made it visible; a CANCEL that commits removes a
//     scheduled event, which never becomes visible then, and a receipt of
//     an event that became visible, that a CANCEL canceled, or that an
//     entry deleted, makes its CANCEL fail; at most one scheduled event of a
//     Stream and a tenant holds a name (EV-5).
//     It runs ALTER TABLE: the entry of each change writes the definition
//     that its statement gives the table, with the IDs of the columns and of
//     the fields of each Struct, and the value of the rows from before an
//     added column (TX-2), and the rows of the table follow the change by
//     those IDs. A transaction that ran across a rename commits with the
//     names of its snapshot (TX-3).
//     It follows the state of each Consumer on each shard through the
//     committed entries, with the record of the Consumers of the run
//     (ConsumeRecord), and finds the cause of each move of an event: an
//     event leaves a Consumer only with an ACK, a move to the DLQ, or a
//     deletion of the event or of its tenant (EV-2); an event whose ACK
//     committed, or that is in the DLQ, is not delivered again, and a
//     transaction that ACKs an event, and writes its effect, commits once
//     for it (EV-3); each settlement that commits names a delivery in
//     process before its deadline (EV-4); a first delivery leaves no older
//     event of its tenant waiting with a free ordering key (EV-5); at most
//     one event of an ordering key is in process (EV-6); a first delivery
//     keeps max_delivering_per_tenant (EV-7); two tenants of a shard that can
//     take deliveries get them in turn (EV-8); a DLQ holds at most its
//     dead_letter_max_bytes, and of each tenant its
//     dead_letter_max_bytes_per_tenant (EV-9); and PURGE TENANT deletes the state of the
//     Consumers for its tenant, with writes that do not grow with its
//     events (TN-2). A read of dead_letters() after the load returns what
//     the entries hold (TX-2).
//     It follows the fence of each tenant through the committed entries
//     (package fencecheck): a request of a tenant commits, and succeeds, only on
//     a fence that passes its fence_token, and fails with TENANT_FENCED only
//     on one that refuses it, FENCE TENANT and UNFENCE TENANT write the
//     fences that their requests give, no entry delivers an event of a
//     fenced tenant, and the entry of a new fence gives back each delivery
//     of the tenant with one delivery less (TN-4). Two tenants of which one
//     is fenced do not count for EV-8. The reads of the fences, and the reads
//     with CROSS TENANT and EXCLUDING FENCED, return the fences and the rows
//     of a state of their window (TX-3). A SET AUTO_INCREMENT raises its
//     counter in its entry, and the numbers after it in the batch are above
//     its value, and a read of system.auto_increments returns the values of
//     the counters in the scope of its mode at a state of its window
//     (package tablecheck).
//   - CheckRunTransactions also invokes package diskfullcheck to validate
//     life-scoped DiskSpaceWindow ordering and DISK_FULL rejection and reclaim
//     admission rules over operations and committed entries (OP-2), and
//     consumercheck.CheckDiskFull to validate consumer control and settlement
//     rules under DISK_FULL (OP-2). It invokes package authcheck with
//     per-operation auth snapshot grant checks reconstructed from committed
//     Meta auth state so TN-3 system view scope, LINK target SELECT, and
//     revoked idempotency replay rules are enforced across auth runs.
//   - CheckSerial and CheckSerialState check TX-3 on a serial run: the
//     batches of a run on a server, sent again one at a time, in the commit
//     order, to a new server, with the values of NOW() and uuidv7(), and the
//     numbers of the AUTO_INCREMENT columns, that the run recorded.
//   - CheckState checks TX-5 on a committed state: the primary keys, NULL,
//     the unique constraints, the CHECK constraints, the links, and the
//     entries of the indexes.
//   - CheckRemovedKeys checks TX-2 on a committed state: no key remains of
//     a dropped table, or of a range that a committed entry deleted.
//   - CheckRefKV checks OP-3 on the projection of the SHARED tables (RefKV)
//     that a server keeps at its stop: at the position of the Global Shard,
//     it holds the catalog and the SHARED tables of the Global Shard, byte
//     for byte.
//   - CheckModel checks TX-2 at the unit of an entry, without a State
//     Machine: it compares the two layers with a model of the committed
//     entries. A run on a server checks the layers of each shard.
//   - CheckOnlineChanges checks OP-1 on a run on a server: the entries of an
//     immediate ALTER TABLE, on Meta and in the sync of the catalog to each
//     Data Shard, rewrite no row, and a transaction that ran across a DROP
//     COLUMN and touched no dropped column does not fail with a conflict.
//   - CheckReplay checks that a replay of the committed entries builds the
//     state of the run, from the empty state and from a checkpoint. The
//     digest of a state leaves out the keys of the columnar projection, so
//     the replay from the empty state, with no .cpart file, has the digest
//     of a state with its files (CL-2).
//   - CheckAnalytics checks the queries of FILL, of the sketches, and of the
//     links that the server folds for each tenant (TX-3, TX-4, TX-5).
//   - CheckColumnarShard checks the columnar projection of the state that a
//     server kept for each shard at its stop, with the .cpart files of its
//     Columnar Store: a reader of the files and of the KV Store reads the
//     rows of the KV Store (CL-1), the name of each file is the digest of
//     its bytes, and a new encode of its rows gives its bytes (CL-3), and no
//     file leaks, nor holds rows that a purge, a truncate, or a drop deleted
//     without the time of the deletion (CL-4).
//   - CheckLeaderTime checks TX-7 on the committed entries.
//   - CheckClock invokes package clockcheck to independently validate
//     stamp/date ordering and harness clock bounds (TX-7), bounded age
//     deletion against min(W, D) for table TTL (JB-5), Stream max_age (EV-9),
//     DLQ dead_letter_max_age (EV-2), completed_max_age (EV-12), and
//     idempotency expiry and second execution (TX-6), plus monotonic
//     running-time rules for Consumer ack_wait (EV-4) and interactive
//     transaction snapshot lifetime and SNAPSHOT_EXPIRED (TX-4).
//   - CheckStop checks EL-3 on a recorded stop. A stop after the storage
//     engine of the test-only build found a violation of one of its
//     invariants (SE-3, SE-4, SE-5, SE-7, SE-11) is a violation of it.
//   - CheckOutputLeaks checks EL-1 on errors and server log lines so no
//     page_token, receipt, name of an event, or fence_token of the load
//     appears in either, and CheckFenceTokenLeaks checks that no committed
//     entry and no state that a server kept holds a fence_token.
//   - CheckOpened checks SE-1 on the Table / State layer that a start opens
//     after a crash, and CheckViews checks SE-2 on the views that a life
//     held while it applied later entries.
//   - A run of a fault on a server checks SE-6 after a changed bit of a data
//     file of the storage engine, and SE-10 after a failed write to a file
//     of the engine.
//
// CheckRunTransactions runs the checks of the transactions in three passes,
// each of which reads only what the passes before it finished:
//
//  1. attribute decodes each commit, finds its marker, gives it to the
//     operation of the marker and to each send of its key, and matches the
//     sends of each key that committed more than once to its commits
//     (idempotency.Tracker.AssignMultiCommitOps).
//  2. apply builds the state of the commits in their order and checks each
//     entry against the statements of its batch, on the state before it. The
//     floor of the reads of the SHARED tables of a commit starts at the send
//     that the first pass gave it (idempotency.Tracker.CommitterStart).
//  3. The checks of the reads, of the pages, of the Streams, of the
//     outbox, of the Consumers, and of the Schedules, and the plan of the
//     serial run (SerialPlan), read the state of every commit.
//
// The checks of the outbox (package outboxcheck) read the entries only of a
// run whose history holds a request of the outbox (outboxcheck.UsesOutbox):
// the second pass
// applies each entry to them, and the third gives them the DROP OUTBOX
// statements of the history, each with the commit times of the requests
// around it, and the commit time after which the history says that the
// background work of the node had ended (ConsumeOutboxSettled).
//
// A statement of a transaction that ran across RENAME TO or RENAME COLUMN
// of a table, or of a Stream or a Queue of the changes, binds against the
// catalog of its snapshot, with the Streams and the Queues of that state
// (ddlcheck.Checker.EventsCatalog), and runs by the IDs of that binding
// (tablecheck.RenamedSteps): a
// query of the tables or of the events, a write of a table, and an EMIT.
// The serial run sends it, and the checks of the Streams read its EMIT, in
// the canonical text of the names of the state before its entry
// (sqlmodel.Unparse), which keeps the names of the columns of the snapshot
// by AS. A commit on a Data Shard that reads a SHARED table runs so on the
// latest Shard 0 state, or on a Shard 0 state with the names of the
// snapshot (checkEntry), whose rows it reads by the ID of the table in the
// columns of the state before its entry (sharedcheck.SharedAt). When the
// Meta commits after the snapshot change no object of the commit but the
// SHARED tables that it reads, the commit comes before them in the serial
// order with its own statements (sharedcheck.LinearizesBefore).
//
// The fixtures of testdata/scripts are histories of runs of scripts on a
// server, which test/harness writes (TestCheckScriptFixtures), for the
// tests of the parts of the checks that read such a history.
package check
