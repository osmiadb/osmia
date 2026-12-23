// Package diskfull holds the stateless DISK_FULL admission rules shared by
// queryprocessor and queryprocessor/internal/interactive.
//
// # Invariants
//
//   - Normalize always returns a non-nil predicate, defaulting nil to false.
//   - TxSummary fails closed: DiskFullRejectClient, DiskFullAdmitCatalogDrop in
//     data-plane transactions, any step after UNFENCE TENANT, or FENCE TENANT
//     paired with anything other than PURGE TENANT and an optional trailing
//     UNFENCE TENANT are rejected.
//   - ExecuteCatalogTx admits only DROP DDL statements (all steps must be
//     DiskFullAdmitCatalogDrop).
//   - Err and ErrIdempotencyTTL are the only constructors of a client-facing
//     admission rejection, and each records the disk_full_rejected scene, so
//     callers record nothing.
//   - Idempotency TTLs strictly greater than MaxIdempotencyTTL (1 hour) are
//     rejected while disk space is full.
package diskfull

import (
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// MaxIdempotencyTTL is the maximum idempotency_ttl accepted for new writes
// while free disk space is below disk_write_stop_bytes.
const MaxIdempotencyTTL = time.Hour

func neverFull() bool { return false }

// Normalize returns fn when non-nil, or a predicate that always reports false.
func Normalize(fn func() bool) func() bool {
	if fn == nil {
		return neverFull
	}
	return fn
}

// IsFull reports whether fn is non-nil and currently returns true.
func IsFull(fn func() bool) bool {
	return fn != nil && fn()
}

// Err returns a DISK_FULL error carrying msg.
func Err(msg dberr.Msg) error {
	testport.Scene(testport.DiskFullRejected)
	return dberr.NewMsg(reasons.DiskFull, msg)
}

// ErrIdempotencyTTL returns a DISK_FULL error reporting that ttl exceeds
// MaxIdempotencyTTL while disk space is full.
func ErrIdempotencyTTL(ttl time.Duration) error {
	testport.Scene(testport.DiskFullRejected)
	return dberr.NewMsg(
		reasons.DiskFull,
		dberr.Sprintf("idempotency_ttl %s exceeds the limit of %s while disk space is below disk_write_stop_bytes; retry with a shorter TTL or after freeing disk space", ttl, MaxIdempotencyTTL),
	)
}

// CheckIdempotencyTTL refuses non-replayed requests whose idempotency_ttl
// exceeds MaxIdempotencyTTL while full is true.
func CheckIdempotencyTTL(full, hasKey bool, ttl time.Duration) error {
	if full && hasKey && ttl > MaxIdempotencyTTL {
		return ErrIdempotencyTTL(ttl)
	}
	return nil
}

// TxSummary accumulates bound statement classifications across a single batch
// or interactive transaction to enforce cross-step DISK_FULL rules.
type TxSummary struct {
	steps           int
	sawFence        bool
	sawPurge        bool
	sawUnfence      bool
	sawOtherExempt  bool
	sawReject       bool
	sawCatalogDrop  bool
	sawAfterUnfence bool
}

// Add records the classification of the next statement in the transaction.
func (s *TxSummary) Add(class bind.DiskFullClass) {
	if s.sawUnfence {
		s.sawAfterUnfence = true
	}
	switch class {
	case bind.DiskFullAdmitClient:
		s.sawOtherExempt = true
	case bind.DiskFullAdmitPurge:
		s.sawPurge = true
	case bind.DiskFullAdmitFence:
		s.sawFence = true
	case bind.DiskFullAdmitUnfence:
		s.sawUnfence = true
	case bind.DiskFullAdmitCatalogDrop:
		s.sawCatalogDrop = true
	case bind.DiskFullRejectClient:
		s.sawReject = true
	}
	s.steps++
}

// AdmitData reports whether a data-plane transaction (ExecuteTx or interactive
// Transaction) described by s is exempt from DISK_FULL.
//
// FENCE TENANT [REPLACE|FORCE] is admitted only standalone (1 step) or paired
// solely with PURGE TENANT [FORCE] and an optional trailing UNFENCE TENANT
// [FORCE]. UNFENCE TENANT [FORCE] without a leading FENCE is admitted whenever
// every other step in the transaction is exempt.
func (s TxSummary) AdmitData() bool {
	if s.sawReject || s.sawCatalogDrop || s.sawAfterUnfence {
		return false
	}
	if s.sawFence {
		return s.steps == 1 || (s.sawPurge && !s.sawOtherExempt)
	}
	return true
}

// AdmitCatalog reports whether a catalog transaction (ExecuteCatalogTx)
// described by s is exempt from DISK_FULL. Only DROP DDL statements pass.
func (s TxSummary) AdmitCatalog() bool {
	return !s.sawReject && !s.sawAfterUnfence && !s.sawFence && !s.sawUnfence && !s.sawPurge && !s.sawOtherExempt
}

// Admit reports whether s is exempt for a catalog (hasDDL == true) or
// data-plane (hasDDL == false) transaction.
func (s TxSummary) Admit(hasDDL bool) bool {
	if hasDDL {
		return s.AdmitCatalog()
	}
	return s.AdmitData()
}

// AdmitStep checks whether adding class (of parsed statement stmt) to summary
// remains admissible when full is true. On rejection it returns DISK_FULL
// without mutating summary.
func AdmitStep(full, hasDDL bool, summary *TxSummary, class bind.DiskFullClass, stmt syntax.Statement) error {
	next := *summary
	next.Add(class)
	if full && !next.Admit(hasDDL) {
		return Err(stepMessage(hasDDL, next, class, stmt))
	}
	*summary = next
	return nil
}

// AdmitInteractiveCommit verifies summary and idempotency TTL at interactive
// commit time and returns whether the transaction qualifies as exempt under
// DISK_FULL rules.
func AdmitInteractiveCommit(full bool, summary TxSummary, hasKey bool, ttl time.Duration) (admit bool, err error) {
	if err := CheckIdempotencyTTL(full, hasKey, ttl); err != nil {
		return false, err
	}
	admit = summary.AdmitData() && (!hasKey || ttl <= MaxIdempotencyTTL)
	if full && !summary.AdmitData() {
		return false, Err(dberr.Sprintf("the transaction is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying"))
	}
	return admit, nil
}

func stepMessage(hasDDL bool, next TxSummary, class bind.DiskFullClass, stmt syntax.Statement) dberr.Msg {
	kind := dberr.IdentOf(stmt.Kind())
	if next.sawFence && class != bind.DiskFullRejectClient && class != bind.DiskFullAdmitCatalogDrop {
		return dberr.Sprintf("%s cannot be combined with FENCE TENANT while disk space is below disk_write_stop_bytes; run FENCE TENANT alone or only with PURGE TENANT and optional trailing UNFENCE TENANT", kind)
	}
	if hasDDL {
		return dberr.Sprintf("%s is rejected in ExecuteCatalogTx while disk space is below disk_write_stop_bytes; only DROP statements run until disk space recovers", kind)
	}
	return dberr.Sprintf("%s is rejected while disk space is below disk_write_stop_bytes; free disk space with DROP, TRUNCATE, PURGE TENANT, or DROP OUTBOX before retrying", kind)
}
