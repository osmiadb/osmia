package adjudicator

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/kvstage"
)

// domainExtensions dispatches commitrequest.DomainOps to registered
// kvstage.DomainExtension implementations without importing domain packages.
type domainExtensions struct {
	byKind map[commitrequest.DomainKind]kvstage.DomainExtension
}

func newDomainExtensions(list []kvstage.DomainExtension) domainExtensions {
	if len(list) == 0 {
		return domainExtensions{}
	}
	byKind := make(map[commitrequest.DomainKind]kvstage.DomainExtension, len(list))
	for i, ext := range list {
		if ext == nil {
			panic(fmt.Sprintf("adjudicator.Start: Extensions[%d] is nil", i))
		}
		k := ext.Kind()
		if _, dup := byKind[k]; dup {
			panic(fmt.Sprintf("adjudicator.Start: duplicate DomainExtension for kind %s", k))
		}
		byKind[k] = ext
	}
	return domainExtensions{byKind: byKind}
}

type domainOpGroup struct {
	kind commitrequest.DomainKind
	ext  kvstage.DomainExtension
	ops  []commitrequest.DomainOp
}

// validateDomainOp rejects nil or unexpected concrete types (including
// typed-nil pointer receivers on the value-receiver DomainOp interface).
func validateDomainOp(i, n int, op commitrequest.DomainOp) error {
	if op == nil {
		return fmt.Errorf("domain operation %d of %d is nil", i, n)
	}
	switch v := op.(type) {
	case commitrequest.EventEmit:
		if v.Event == 0 {
			return fmt.Errorf("domain operation %d of %d names event 0", i, n)
		}
		return nil
	case commitrequest.EventTruncate:
		if v.Event == 0 {
			return fmt.Errorf("domain operation %d of %d names event 0", i, n)
		}
		return nil
	case commitrequest.EventPurgeTenant:
		if v.Event == 0 {
			return fmt.Errorf("domain operation %d of %d names event 0", i, n)
		}
		return nil
	case commitrequest.EventExpire:
		if v.Event == 0 {
			return fmt.Errorf("domain operation %d of %d names event 0", i, n)
		}
		if v.MaxAgeMicros <= 0 {
			return fmt.Errorf("domain operation %d of %d expires event %d with non-positive max_age %d", i, n, v.Event, v.MaxAgeMicros)
		}
		return nil
	default:
		return fmt.Errorf("domain operation %d of %d has unsupported type %T", i, n, op)
	}
}

func (e domainExtensions) group(ops []commitrequest.DomainOp) ([]domainOpGroup, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	grouped := map[commitrequest.DomainKind][]commitrequest.DomainOp{}
	var kinds []commitrequest.DomainKind
	for _, op := range ops {
		k := op.Domain()
		if _, seen := grouped[k]; !seen {
			kinds = append(kinds, k)
		}
		grouped[k] = append(grouped[k], op)
	}
	slices.Sort(kinds)
	out := make([]domainOpGroup, len(kinds))
	for i, k := range kinds {
		ext, ok := e.byKind[k]
		if !ok {
			return nil, fmt.Errorf("commit request has domain operations for unregistered kind %s", k)
		}
		out[i] = domainOpGroup{kind: k, ext: ext, ops: grouped[k]}
	}
	return out, nil
}

func (e domainExtensions) check(req commitrequest.Request, read commitrequest.ReadState) ([]domainOpGroup, error) {
	if len(req.DomainOps) == 0 {
		return nil, nil
	}
	if read == nil {
		return nil, fmt.Errorf("commit request has %d domain operations, but the Adjudicator has no ReadState reader", len(req.DomainOps))
	}
	for i, op := range req.DomainOps {
		if err := validateDomainOp(i, len(req.DomainOps), op); err != nil {
			return nil, err
		}
		if op.RunsAlone() && (len(req.DomainOps) > 1 || len(req.StreamOps) > 0 || len(req.Mutations) > 0 || len(req.Marks) > 0 || len(req.CommitFills) > 0 || req.EmitCompletion.IsSome()) {
			return nil, fmt.Errorf("domain operation %d of %d is a %T, which runs alone in its request", i, len(req.DomainOps), op)
		}
	}
	if !req.CatalogChange.IsSome() {
		for i, m := range req.Mutations {
			if touchesStreams(m) {
				return nil, fmt.Errorf("commit request has %d domain operations, and its mutation %d writes stream or event state", len(req.DomainOps), i)
			}
		}
		for i, cf := range req.CommitFills {
			if touchesStreams(logentryPutKey(cf.Key)) {
				return nil, fmt.Errorf("commit request has %d domain operations, and its commit fill %d writes stream or event state", len(req.DomainOps), i)
			}
		}
	}
	groups, err := e.group(req.DomainOps)
	if err != nil {
		return nil, err
	}
	for _, g := range groups {
		if err := g.ext.Check(g.ops, len(req.Mutations) > 0, req.CatalogChange.IsSome()); err != nil {
			return nil, err
		}
	}
	return groups, nil
}

func (e domainExtensions) initWants(pre *streamLoads, groups []domainOpGroup) *streamLoads {
	if len(groups) == 0 {
		return pre
	}
	if pre == nil {
		pre = newStreamLoads()
	}
	for _, g := range groups {
		g.ext.InitialWants(pre.kv, g.ops)
	}
	return pre
}

func (e domainExtensions) decide(cache *kvstage.Cache, loads *kvstage.Loads, dctx kvstage.DecisionContext, groups []domainOpGroup) (kvstage.DomainDecision, bool, error) {
	if len(groups) == 0 {
		return kvstage.DomainDecision{}, false, nil
	}
	var merged kvstage.DomainDecision
	var g kvstage.PreloadGather
	for _, grp := range groups {
		stage := cache.NewStage(loads)
		dec, ab, ok := kvstage.Gather(&g, grp.ext.Decide(stage, dctx, grp.ops))
		if !ok {
			if ab.IsFault() {
				return kvstage.DomainDecision{}, false, ab.Err()
			}
			continue
		}
		merged.Mutations = append(merged.Mutations, dec.Mutations...)
		merged.CachePoints = append(merged.CachePoints, dec.CachePoints...)
		merged.CacheWindows = append(merged.CacheWindows, dec.CacheWindows...)
		merged.CacheRanges = append(merged.CacheRanges, dec.CacheRanges...)
		merged.ConflictWrites = append(merged.ConflictWrites, dec.ConflictWrites...)
		merged.AssignedEmits = append(merged.AssignedEmits, dec.AssignedEmits...)
		merged.Emitted = append(merged.Emitted, dec.Emitted...)
		merged.More = merged.More || dec.More
		merged.NextDue = merged.NextDue.Merge(dec.NextDue)
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		if ab.IsFault() {
			return kvstage.DomainDecision{}, false, ab.Err()
		}
		return kvstage.DomainDecision{}, true, nil
	}
	return merged, false, nil
}

func hasDomainEmitOp(ops []commitrequest.DomainOp) bool {
	return slices.ContainsFunc(ops, func(op commitrequest.DomainOp) bool {
		return op != nil && op.AssignsEmit()
	})
}

func mergeAssignedEmits(legacy, domain []commitrequest.AssignedEmit, order []commitrequest.DomainKind) ([]commitrequest.AssignedEmit, error) {
	if len(order) == 0 {
		if len(legacy) > 0 && len(domain) > 0 {
			return nil, dberr.Internal(errors.New("commit request mixes legacy stream and domain emits without EmitOrder"))
		}
		if len(domain) > 0 {
			return domain, nil
		}
		return legacy, nil
	}
	if len(order) != len(legacy)+len(domain) {
		return nil, dberr.Internal(fmt.Errorf("commit request EmitOrder has %d entries, want %d (legacy=%d, domain=%d)", len(order), len(legacy)+len(domain), len(legacy), len(domain)))
	}
	out := make([]commitrequest.AssignedEmit, 0, len(order))
	li, di := 0, 0
	for i, k := range order {
		switch k {
		case commitrequest.DomainLegacyStream:
			if li >= len(legacy) {
				return nil, dberr.Internal(fmt.Errorf("commit request EmitOrder[%d] expects legacy_stream emit, but only %d were assigned", i, len(legacy)))
			}
			out = append(out, legacy[li])
			li++
		case commitrequest.DomainEvent:
			if di >= len(domain) {
				return nil, dberr.Internal(fmt.Errorf("commit request EmitOrder[%d] expects event emit, but only %d were assigned", i, len(domain)))
			}
			out = append(out, domain[di])
			di++
		default:
			return nil, dberr.Internal(fmt.Errorf("commit request EmitOrder[%d] has unknown domain kind %d", i, k))
		}
	}
	return out, nil
}
