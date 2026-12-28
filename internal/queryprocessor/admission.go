package queryprocessor

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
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

type admitReq struct {
	reqKind         idempotency.RecordKind
	isCatalog       bool
	probe           admission.Probe
	checkTTLInAdmit bool
	key             *keyOfBatch
	fence           fencetoken.Digest
	fenceCaller     func() (keyspace.FenceCaller, error)
	authPrincipal   authz.Principal
	parsed          []*syntax.Parsed
	batch           *batchRun
	probeFn         func(key admission.KeyLookup) (authErr, bindErr error)
	onConflict      func()
}

type admitOut struct {
	first     *exec.Result
	firstAuth firstStepAuth
	replayed  bool
	replaced  int64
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
// and enforces DISK_FULL idempotency TTL when checkTTLInAdmit is set.
func (p *Processor) admit(ctx context.Context, tx *txn.Tx, r admitReq) (admitOut, error) {
	tn := tx.Tenant()
	_, hasTenant := tn.Get()
	var (
		cf       = admission.NoTenant()
		curFence keyspace.TenantFence
		isFenced bool
	)
	if hasTenant {
		tx.RequireFence(r.fence, r.fenceCaller)
		var err error
		curFence, isFenced, err = interactive.FenceAt(tx.Lookup, tn)
		if err != nil {
			return admitOut{}, err
		}
		if isFenced {
			cf = admission.Fenced(curFence.TokenDigest, r.fence)
		} else {
			cf = admission.Unfenced(r.fence)
		}
	}
	key, err := p.peekAdmissionKey(ctx, tx, r.key, r.authPrincipal, r.isCatalog, tx.CatalogVersion())
	if err != nil {
		return admitOut{}, err
	}
	apply := func(d admission.Decision, first *exec.Result, firstAuth firstStepAuth) (admitOut, error) {
		switch v := d.(type) {
		case admission.Refuse:
			return admitOut{}, v.Err
		case admission.KeyReused:
			if r.onConflict != nil {
				r.onConflict()
			}
			return admitOut{}, idempotency.KeyReused(v.Record, v.Kind)
		case admission.Replay:
			if r.batch != nil {
				wm, done, rerr := p.replayPeeked(ctx, tx, r.batch, v.Record)
				r.batch.watermark = wm
				return admitOut{replayed: done}, rerr
			}
			r.key.replayed = true
			if rerr := r.key.Replay(v.Record.Response); rerr != nil {
				return admitOut{}, rerr
			}
			return admitOut{replayed: true}, nil
		case admission.Run:
			if r.key != nil {
				r.key.replaced = v.ReplacedBytes
				if _, _, gerr := tx.Get(nil, r.key.record); gerr != nil {
					return admitOut{}, gerr
				}
			}
			if r.checkTTLInAdmit {
				hasKey, keyTTL := batchKeyTTL(r.key)
				if terr := diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL); terr != nil {
					return admitOut{}, terr
				}
			}
			return admitOut{first: first, firstAuth: firstAuth, replaced: v.ReplacedBytes}, nil
		case admission.NeedProbe:
			return admitOut{}, dberr.Internal(errors.New("unexpected NeedProbe admission decision"))
		default:
			return admitOut{}, dberr.Internal(errors.New("unknown admission decision"))
		}
	}

	if d := admission.Decide(key, cf, r.probe); !isNeedProbe(d) {
		return apply(d, nil, firstStepAuth{})
	}
	if r.probeFn != nil {
		authErr, bindErr := r.probeFn(key)
		if authErr != nil {
			return admitOut{}, authErr
		}
		if bd := admission.BeforeFenceStep(key, cf, r.reqKind, bindErr); !isNeedProbe(bd) {
			return apply(bd, nil, firstStepAuth{})
		}
		return p.admitAfterProbe(ctx, tx, r, hasTenant, curFence, isFenced, key, bindErr, apply)
	}
	if bd := admission.BeforeFenceStep(key, cf, r.reqKind, nil); !isNeedProbe(bd) {
		return apply(bd, nil, firstStepAuth{})
	}
	return p.admitAfterProbe(ctx, tx, r, hasTenant, curFence, isFenced, key, nil, apply)
}

func isNeedProbe(d admission.Decision) bool {
	_, ok := d.(admission.NeedProbe)
	return ok
}

func (p *Processor) admitAfterProbe(
	ctx context.Context,
	tx *txn.Tx,
	r admitReq,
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
		if len(r.parsed) > 0 {
			if _, isFence := r.parsed[0].Statement.(*syntax.FenceTenant); isFence {
				b := r.batch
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
		if len(r.parsed) > 0 {
			u := batchUnfence(r.parsed)
			tr.Unfence, tr.UnfenceAlone = u.Unfence, u.UnfenceAlone
		}
		if _, ferr := commitrequest.DecideFence(curFence, isFenced, commitrequest.FencePrecondition{Token: r.fence}, tr); ferr != nil {
			fenceErr = p.fenceError(tn, ferr)
		}
	}
	return apply(admission.Finish(key, fenceErr, r.reqKind, bindErr), first, firstAuth)
}

func (p *Processor) admitBatchRun(ctx context.Context, tx *txn.Tx, b *batchRun) (admitOut, error) {
	if b.auth == nil {
		return admitOut{}, dberr.Internal(errors.New("batch authorization is missing"))
	}
	b.diskFull = diskfull.TxSummary{}
	probe := admission.ProbeAlways
	reqKind := idempotency.RecordOfExecuteTx
	if b.hasDDL {
		probe = admission.ProbeRecordedOnly
		reqKind = idempotency.RecordOfExecuteCatalogTx
	}
	return p.admit(ctx, tx, admitReq{
		reqKind:         reqKind,
		isCatalog:       b.hasDDL,
		probe:           probe,
		checkTTLInAdmit: !b.hasDDL,
		key:             b.key,
		fence:           b.fence,
		fenceCaller:     b.fenceCaller,
		authPrincipal:   b.auth.principal(),
		parsed:          b.parsed,
		batch:           b,
		probeFn: func(key admission.KeyLookup) (error, error) {
			rec, isRec := key.(admission.Recorded)
			allowBindNotFound := isRec && !rec.SameRequest
			if b.hasDDL {
				if isRec {
					return p.auth.catalogSteps(ctx, tx, b, allowBindNotFound), nil
				}
				return nil, nil
			}
			return p.auth.batchSteps(ctx, tx, b, allowBindNotFound)
		},
		onConflict: func() {
			if b.runs > 0 {
				p.countConflict(kindBatch, b.limited, &b.tenant)
			}
		},
	})
}
