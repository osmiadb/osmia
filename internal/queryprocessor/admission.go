package queryprocessor

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/admission"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

//sumtype:decl
type admitEntry interface{ admitEntry() }

//exhaustruct:enforce
type admitBatchEntry struct {
	batch *batchRun
}

//exhaustruct:enforce
type admitJobEntry struct {
	key       *keyOfBatch
	fence     fencetoken.Digest
	isCatalog bool
	cap       auth.JobCap
	probe     func(key admission.KeyLookup) (authErr, bindErr error)
}

func (admitBatchEntry) admitEntry() {}
func (admitJobEntry) admitEntry()   {}

type admitMeta struct {
	reqKind     idempotency.RecordKind
	isCatalog   bool
	probe       admission.Probe
	key         *keyOfBatch
	fence       fencetoken.Digest
	fenceCaller func() (keyspace.FenceCaller, error)
	principal   authz.Principal
}

func extractAdmitMeta(entry admitEntry) (admitMeta, error) {
	switch e := entry.(type) {
	case admitBatchEntry:
		b := e.batch
		if b == nil || b.auth == nil {
			return admitMeta{}, dberr.Internal(errors.New("batch authorization is missing"))
		}
		probe := admission.ProbeAlways
		reqKind := idempotency.RecordOfExecuteTx
		if b.hasDDL {
			probe = admission.ProbeRecordedOnly
			reqKind = idempotency.RecordOfExecuteCatalogTx
		}
		return admitMeta{
			reqKind:     reqKind,
			isCatalog:   b.hasDDL,
			probe:       probe,
			key:         b.key,
			fence:       b.fence,
			fenceCaller: b.fenceCaller,
			principal:   b.auth.principal(),
		}, nil
	case admitJobEntry:
		if e.probe == nil {
			return admitMeta{}, dberr.Internal(errors.New("job admission probe is missing"))
		}
		return admitMeta{
			reqKind:   idempotency.RecordOfStartJob,
			isCatalog: e.isCatalog,
			probe:     admission.ProbeAlways,
			key:       e.key,
			fence:     e.fence,
			fenceCaller: func() (keyspace.FenceCaller, error) {
				return keyspace.FenceCaller{}, dberr.Internal(errors.New("StartJob cannot execute FENCE TENANT"))
			},
			principal: e.cap.Principal(),
		}, nil
	default:
		return admitMeta{}, dberr.Internal(errors.New("unknown admission entry"))
	}
}

type admitOut struct {
	first     *exec.Result
	firstAuth firstStepAuth
	replayed  bool
}

func splitBindSlotErr(err error) (slotErr, bindErr error) {
	if se, ok := errors.AsType[*bind.SlotError](err); ok {
		return se.Err, nil
	}
	return nil, err
}

// admit coordinates the single request admission sequence across batch and
// StartJob entries: peek idempotency state, evaluate admission.Decide, run
// incoming authorization and probe when required, run admission.BeforeFenceStep,
// execute any leading FENCE TENANT step and evaluate the fence transition via
// commitrequest.DecideFence (mapped once via p.fenceError), and finish via
// admission.Finish. On Run with a key, it records the OCC read tx.Get(nil, key)
// and enforces DISK_FULL idempotency TTL for non-catalog batch entries.
func (p *Processor) admit(ctx context.Context, tx *txn.Tx, entry admitEntry) (admitOut, error) {
	meta, err := extractAdmitMeta(entry)
	if err != nil {
		return admitOut{}, err
	}
	tn := tx.Tenant()
	_, hasTenant := tn.Get()
	var (
		cf       = admission.NoTenant()
		curFence keyspace.TenantFence
		isFenced bool
	)
	if hasTenant {
		tx.RequireFence(meta.fence, meta.fenceCaller)
		curFence, isFenced, err = interactive.FenceAt(tx.Lookup, tn)
		if err != nil {
			return admitOut{}, err
		}
		if isFenced {
			cf = admission.Fenced(curFence.TokenDigest, meta.fence)
		} else {
			cf = admission.Unfenced(meta.fence)
		}
	}
	key, err := p.peekAdmissionKey(ctx, tx, meta.key, meta.principal, meta.isCatalog, tx.CatalogVersion())
	if err != nil {
		return admitOut{}, err
	}
	apply := func(d admission.Decision, first *exec.Result, firstAuth firstStepAuth) (admitOut, error) {
		switch v := d.(type) {
		case admission.Refuse:
			return admitOut{}, v.Err
		case admission.KeyReused:
			if be, ok := entry.(admitBatchEntry); ok && be.batch.runs > 0 {
				p.countConflict(kindBatch, be.batch.limited, &be.batch.tenant)
			}
			return admitOut{}, idempotency.KeyReused(v.Record, v.Kind)
		case admission.Replay:
			switch e := entry.(type) {
			case admitBatchEntry:
				wm, st, done, rerr := p.replayPeeked(ctx, tx, e.batch, v.Record)
				e.batch.watermark = wm
				e.batch.stamp = st
				return admitOut{replayed: done}, rerr
			case admitJobEntry:
				meta.key.replayed = true
				if rerr := meta.key.Replay(v.Record.Response); rerr != nil {
					return admitOut{}, rerr
				}
				return admitOut{replayed: true}, nil
			default:
				return admitOut{}, dberr.Internal(errors.New("unknown admission entry"))
			}
		case admission.Run:
			if meta.key != nil {
				meta.key.replaced = v.ReplacedBytes
				if _, _, gerr := tx.Get(nil, meta.key.record); gerr != nil {
					return admitOut{}, gerr
				}
			}
			if be, ok := entry.(admitBatchEntry); ok && !be.batch.hasDDL {
				hasKey, keyTTL := batchKeyTTL(meta.key)
				if terr := diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL); terr != nil {
					return admitOut{}, terr
				}
			}
			return admitOut{first: first, firstAuth: firstAuth}, nil
		case admission.NeedProbe:
			return admitOut{}, dberr.Internal(errors.New("unexpected NeedProbe admission decision"))
		default:
			return admitOut{}, dberr.Internal(errors.New("unknown admission decision"))
		}
	}

	if d := admission.Decide(key, cf, meta.probe); !isNeedProbe(d) {
		return apply(d, nil, firstStepAuth{})
	}
	var authErr, bindErr error
	switch e := entry.(type) {
	case admitBatchEntry:
		b := e.batch
		rec, isRec := key.(admission.Recorded)
		allowBindNotFound := isRec && !rec.SameRequest
		if b.hasDDL {
			if isRec {
				authErr = p.auth.catalogSteps(ctx, tx, b, allowBindNotFound)
			}
		} else {
			authErr, bindErr = p.auth.batchSteps(ctx, tx, b, allowBindNotFound)
		}
	case admitJobEntry:
		authErr, bindErr = e.probe(key)
	default:
		return admitOut{}, dberr.Internal(errors.New("unknown admission entry"))
	}
	if authErr != nil {
		return admitOut{}, authErr
	}
	if bd := admission.BeforeFenceStep(key, cf, meta.reqKind, bindErr); !isNeedProbe(bd) {
		return apply(bd, nil, firstStepAuth{})
	}
	return p.admitAfterProbe(ctx, tx, entry, meta, hasTenant, curFence, isFenced, key, bindErr, apply)
}

func isNeedProbe(d admission.Decision) bool {
	_, ok := d.(admission.NeedProbe)
	return ok
}

func (p *Processor) admitAfterProbe(
	ctx context.Context,
	tx *txn.Tx,
	entry admitEntry,
	meta admitMeta,
	hasTenant bool,
	curFence keyspace.TenantFence,
	isFenced bool,
	key admission.KeyLookup,
	bindErr error,
	apply func(admission.Decision, *exec.Result, firstStepAuth) (admitOut, error),
) (admitOut, error) {
	var (
		first     *exec.Result
		firstAuth firstStepAuth
		fenceErr  error
	)
	if hasTenant {
		tn := tx.Tenant()
		be, isBatch := entry.(admitBatchEntry)
		if isBatch && len(be.batch.parsed) > 0 {
			b := be.batch
			if _, isFence := b.parsed[0].Statement.(*syntax.FenceTenant); isFence {
				var pre *preboundStep
				if len(b.prebound) > 0 && b.preboundVersion == tx.CatalogVersion() && !tx.WroteCatalog() {
					pre = &b.prebound[0]
				}
				sa, err := b.auth.stmtAuthFor(ctx, p.auth, tx, b.parsed[0].Statement.Kind())
				if err != nil {
					return admitOut{}, AtStep(0, err)
				}
				postLookup := func(class bind.DiskFullClass) error {
					return diskfull.AdmitStep(diskfull.IsFull(p.diskFull), b.hasDDL, &b.diskFull, class, b.parsed[0].Statement)
				}
				var (
					stepPrivs        []idempotency.PrivilegeEntry
					stepNonLifecycle bool
				)
				onBound := func(bound *plancache.Bound, preCat catalog.Reader) error {
					pe, nl, rerr := resolvePrivilegeEntries(preCat, tn, b.hasDDL, bound, b.parsed[0].Statement.Kind())
					if rerr != nil {
						return rerr
					}
					stepPrivs, stepNonLifecycle = pe, nl
					return nil
				}
				ss := stmtStatsOf(p)
				var firstTenant tenantTxAccum
				firstTenant.beginAdmitted(0, time.Time{})
				res, _, firstSample, err := executeWithBound(p.router, tx, p.plans, 0, b.parsed[0], b.steps[0], b.page(0), p.lead, b.readOnly, nil, nil, nil, nil, pre, sa, nil, nil, postLookup, onBound, ss, &firstTenant)
				if err != nil {
					ss.emit(firstSample)
					return admitOut{}, AtStep(0, err)
				}
				first = &res
				firstAuth = firstStepAuth{
					privs:        stepPrivs,
					nonLifecycle: stepNonLifecycle,
					sample:       firstSample,
					elapsed:      firstTenant.execTime,
					scanBytes:    firstTenant.scanBytes,
				}
			}
		}
		tr := tx.FenceTransition()
		if isBatch && len(be.batch.parsed) > 0 {
			u := batchUnfence(be.batch.parsed)
			tr.Unfence, tr.UnfenceAlone = u.Unfence, u.UnfenceAlone
		}
		if _, ferr := commitrequest.DecideFence(curFence, isFenced, commitrequest.FencePrecondition{Token: meta.fence}, tr); ferr != nil {
			fenceErr = p.fenceError(tn, ferr)
		}
	}
	return apply(admission.Finish(key, fenceErr, meta.reqKind, bindErr), first, firstAuth)
}

func (p *Processor) admitBatchRun(ctx context.Context, tx *txn.Tx, b *batchRun) (admitOut, error) {
	if b.auth == nil {
		return admitOut{}, dberr.Internal(errors.New("batch authorization is missing"))
	}
	b.diskFull = diskfull.TxSummary{}
	return p.admit(ctx, tx, admitBatchEntry{batch: b})
}
