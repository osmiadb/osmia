// Package workload owns the black-box workload schemas, object definitions,
// DDL builders, marker codecs, and RPC load generators shared by the
// verification harness (test/harness) and its checkers (test/harness/check).
//
// Dependencies are strictly unidirectional: test/harness imports workload and
// check, and check imports workload. workload imports only value, codec,
// syntax, catalog, and event-decoding packages, plus test/harness/history and
// test/harness/sqlmodel. It imports no live server, node, Adjudicator,
// outbox, delivery, storage engine, binder, planner, executor, sysview, DDL
// engine, test/harness, test/harness/check, or internal/testkit/backgroundtest.
// tools/archcheck enforces these boundaries.
//
// White-box crash-point and fault runners (such as the Journal boundary load,
// server crash loads, and fence/outbox/schedule/unsettled fault drives) stay
// in test/harness, separate from TxLoad.
//
// # Invariants
//
//   - TxOp.Body is a sealed union of ExecuteTxBody, ExecuteTxPageWalkBody,
//     QueryBody, QueryPageWalkBody, TransactionBody, and
//     TransactionPageWalkBody; mutually exclusive mode, probe, cut, pagination,
//     idempotency, and between-request fields live only on the variant that
//     permits them.
//   - Fold-pair comparison batches carry BatchFoldPair (recorded as
//     history.FoldPairExecuteTxProbe) rather than SQL comment tags.
package workload
