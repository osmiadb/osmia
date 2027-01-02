package kvstage

import (
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
)

// DecisionContext supplies the commit-point clock and catalog metadata to a
// DomainExtension during Decide.
type DecisionContext struct {
	CommitTime     ids.Stamp
	CommitDate     ids.EpochMicros
	At             time.Time
	DeletableUpTo  ids.EpochMicros
	CatalogVersion ids.CatalogVersion
}

// EmittedCount records how many events a DomainExtension appended to ObjectID
// in one committed entry.
type EmittedCount struct {
	ObjectID ids.ObjectID
	Count    uint64
}

// DomainDecision holds the mutations, cache updates, conflict ranges, assigned
// emits, metrics counts, and follow-up schedule returned by a DomainExtension.
// Every mutation in Mutations must be covered by CachePoints, CacheWindows, or
// CacheRanges so the shared cache stays fresh.
type DomainDecision struct {
	Mutations      []logentry.Mutation
	CachePoints    []kvcache.Point
	CacheWindows   []*kvcache.Window
	CacheRanges    []commitrequest.Range
	ConflictWrites []commitrequest.Range
	AssignedEmits  []commitrequest.AssignedEmit
	Emitted        []EmittedCount
	More           bool
	NextDue        commitrequest.NextDue
}

// DomainExtension implements the commit-point validation, initial preload
// hints, and deterministic decision logic of one DomainKind outside
// internal/adjudicator.
type DomainExtension interface {
	Kind() commitrequest.DomainKind
	Check(ops []commitrequest.DomainOp, hasMutations bool, catalogChange bool) error
	InitialWants(loads *Loads, ops []commitrequest.DomainOp)
	Decide(stage *Stage, dctx DecisionContext, ops []commitrequest.DomainOp) Step[DomainDecision]
}
