package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type minWatermarkKey struct{}
type watermarkReportKey struct{}
type stampReportKey struct{}

// WithMinWatermark attaches the raw min_watermark token to ctx so Query
// validates and waits for it after scope, fence, and non-single-shard checks
// pass.
func WithMinWatermark(ctx context.Context, raw string) context.Context {
	if raw == "" {
		return ctx
	}
	return context.WithValue(ctx, minWatermarkKey{}, raw)
}

func minWatermarkFrom(ctx context.Context) string {
	raw, _ := ctx.Value(minWatermarkKey{}).(string)
	return raw
}

// WithWatermarkReport attaches report to ctx so Query reports the encoded
// response watermark after execution succeeds.
func WithWatermarkReport(ctx context.Context, report func(string)) context.Context {
	if report == nil {
		return ctx
	}
	return context.WithValue(ctx, watermarkReportKey{}, report)
}

func reportWatermark(ctx context.Context, wm string) {
	if report, ok := ctx.Value(watermarkReportKey{}).(func(string)); ok {
		report(wm)
	}
}

// WithStampReport attaches report to ctx so Query reports the signed response
// stamp after execution succeeds.
func WithStampReport(ctx context.Context, report func(string)) context.Context {
	if report == nil {
		return ctx
	}
	return context.WithValue(ctx, stampReportKey{}, report)
}

func reportStamp(ctx context.Context, st string) {
	if report, ok := ctx.Value(stampReportKey{}).(func(string)); ok {
		report(st)
	}
}

func signStamp(r ShardRouter, st ids.Stamp) (string, error) {
	if _, err := requireDatabaseID(r); err != nil {
		return "", err
	}
	tok, err := r.SignStamp(st)
	if err != nil {
		return "", dberr.Internal(err)
	}
	return tok, nil
}

func maxOptStamp(a, b opt.Val[ids.Stamp]) opt.Val[ids.Stamp] {
	va, hasA := a.Get()
	vb, hasB := b.Get()
	switch {
	case hasA && hasB:
		return opt.Some(max(va, vb))
	case hasA:
		return a
	case hasB:
		return b
	default:
		return opt.None[ids.Stamp]()
	}
}

func maxLeaderTime(a, b opt.Val[ids.Stamp]) ids.Stamp {
	v, _ := maxOptStamp(a, b).Get()
	return v
}

func sharedHandleLeaderTime(shared *snapshots.Handle) opt.Val[ids.Stamp] {
	if shared == nil {
		return opt.None[ids.Stamp]()
	}
	return shared.LeaderTime()
}

func signSnapshotStamp(r ShardRouter, sLT, sharedLT opt.Val[ids.Stamp]) (string, error) {
	return signStamp(r, maxLeaderTime(sLT, sharedLT))
}

func signCommittedOrSnapshotStamp(r ShardRouter, cp opt.Val[commitrequest.CommitPos], sLT, sharedLT opt.Val[ids.Stamp]) (string, error) {
	if pos, ok := cp.Get(); ok {
		return signStamp(r, pos.Stamp)
	}
	return signSnapshotStamp(r, sLT, sharedLT)
}

func encodeReplayStamp(r ShardRouter, cp opt.Val[commitrequest.CommitPos]) (string, error) {
	pos, ok := cp.Get()
	if !ok {
		return "", nil
	}
	return signStamp(r, pos.Stamp)
}

func requireDatabaseID(r ShardRouter) (ids.DatabaseHistory, error) {
	h, ok := r.DatabaseHistory().Get()
	if !ok {
		return ids.DatabaseHistory{}, dberr.New(reasons.LeaderUnavailable, "the database identity is not initialized yet; send the request again once the leader finishes starting")
	}
	return h, nil
}

func encodeWatermarkFromHistory(dh ids.DatabaseHistory, tn tenant.Key, pos watermark.Pos) (string, error) {
	tok, err := watermark.Encode(watermark.Token{
		DatabaseHistory: dh,
		Partition:       sharedrefs.RefTenant(tn),
		Pos:             pos,
	})
	if err != nil {
		return "", dberr.Internal(err)
	}
	return tok, nil
}

func encodeWatermark(r ShardRouter, tn tenant.Key, pos watermark.Pos) (string, error) {
	dh, err := requireDatabaseID(r)
	if err != nil {
		return "", err
	}
	return encodeWatermarkFromHistory(dh, tn, pos)
}

func encodeCommitPosFromHistory(dh ids.DatabaseHistory, tn tenant.Key, cp commitrequest.CommitPos) (string, error) {
	return encodeWatermarkFromHistory(dh, tn, watermark.Pos{
		LSN:            cp.LSN,
		RefLSN:         cp.RefLSN,
		CatalogVersion: cp.CatalogVersion,
		ShardMapEpoch:  cp.ShardMapEpoch,
	})
}

func encodeCommitPos(r ShardRouter, tn tenant.Key, cp commitrequest.CommitPos) (string, error) {
	dh, err := requireDatabaseID(r)
	if err != nil {
		return "", err
	}
	return encodeCommitPosFromHistory(dh, tn, cp)
}

func encodeSnapshotWatermark(r ShardRouter, tn tenant.Key, sLSN, ansLSN logentry.LSN, sharedLSN opt.Val[logentry.LSN], catVer logentry.LSN) (string, error) {
	return encodeWatermark(r, tn, watermark.Pos{
		LSN:            max(sLSN, ansLSN),
		RefLSN:         sharedLSN,
		CatalogVersion: ids.CatalogVersion(catVer),
		ShardMapEpoch:  r.ShardMapEpoch(),
	})
}

func encodeCommittedOrSnapshotWatermark(r ShardRouter, tn tenant.Key, cp opt.Val[commitrequest.CommitPos], sLSN, ansLSN logentry.LSN, sharedLSN opt.Val[logentry.LSN], catVer logentry.LSN) (string, error) {
	if pos, ok := cp.Get(); ok {
		return encodeCommitPos(r, tn, pos)
	}
	return encodeSnapshotWatermark(r, tn, sLSN, ansLSN, sharedLSN, catVer)
}

func encodeReplayWatermark(r ShardRouter, tn tenant.Key, cp opt.Val[commitrequest.CommitPos]) (string, error) {
	pos, ok := cp.Get()
	if !ok {
		return "", nil
	}
	return encodeCommitPos(r, tn, pos)
}

func hasNonAutoIncrementSysview(sysviews []bind.SysviewReq) bool {
	autoName := systemviews.AutoIncrements.Name()
	for _, sv := range sysviews {
		if sv.View.String() != autoName {
			return true
		}
	}
	return false
}

func metaCommittedState(ctx context.Context, r ShardRouter) (ids.CatalogVersion, ids.ShardMapEpoch, error) {
	meta := r.Meta()
	lsn, err := snapshots.ReadLSN(ctx, meta.Journal())
	if err != nil {
		return 0, 0, err
	}
	select {
	case <-meta.Storage().Wait(lsn):
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	if _, err := meta.Storage().Applied(); err != nil {
		return 0, 0, snapshots.StateStopped()
	}
	v, err := meta.Storage().View()
	if err != nil {
		return 0, 0, snapshots.StateStopped()
	}
	catVer := ids.CatalogVersion(v.CatalogVersion())
	epoch := r.ShardMapEpoch()
	rawSM, found, gerr := v.Get(keyspace.ShardMapKey())
	gerr = errors.Join(gerr, v.Close())
	if gerr != nil {
		return 0, 0, gerr
	}
	if found {
		sm, err := shardmap.Unmarshal(rawSM)
		if err != nil {
			return 0, 0, dberr.Internal(err)
		}
		epoch = sm.Epoch
	}
	return catVer, epoch, nil
}

type watermarkBarrier struct {
	minLSN    logentry.LSN
	minCatVer logentry.LSN
	refLSN    opt.Val[logentry.LSN]
}

func enforceMinWatermark(ctx context.Context, p *Processor, targetID ids.ShardID, targetJournal Journal, tn tenant.Key, raw string) (watermarkBarrier, error) {
	wb, _, err := enforceWatermark(ctx, p, targetID, targetJournal, tn, raw, "min_watermark")
	return wb, err
}

// historyRelation is the sealed outcome of comparing a token's
// DatabaseHistory against the current server's DatabaseHistory.
//
//sumtype:decl
type historyRelation interface{ historyRelation() }

type historySame struct{}
type historyDifferentDatabase struct{}
type historyServerNewer struct{}
type historyServerOlder struct{}

func (historySame) historyRelation()              {}
func (historyDifferentDatabase) historyRelation() {}
func (historyServerNewer) historyRelation()       {}
func (historyServerOlder) historyRelation()       {}

// compareHistory compares token against server. A different database ID, or
// the same database ID and history number with a different history ID, yields
// historyDifferentDatabase.
func compareHistory(token, server ids.DatabaseHistory) historyRelation {
	if token.DatabaseID() != server.DatabaseID() {
		return historyDifferentDatabase{}
	}
	switch {
	case server.Number() > token.Number():
		return historyServerNewer{}
	case server.Number() < token.Number():
		return historyServerOlder{}
	case token.HistoryID() != server.HistoryID():
		return historyDifferentDatabase{}
	default:
		return historySame{}
	}
}

func checkHistoryRelation(rel historyRelation, subject, serverNewerAdvice dberr.ConstMsg) error {
	switch rel.(type) {
	case historySame:
		return nil
	case historyDifferentDatabase:
		return dberr.NewMsg(
			reasons.WatermarkInvalid,
			dberr.Sprintf("the field %s belongs to a different database or history", dberr.Const(subject)),
			dberr.Field(reasons.MetadataWatermarkCause, "different_database"),
		)
	case historyServerNewer:
		return dberr.NewMsg(
			reasons.WatermarkInvalid,
			dberr.Sprintf("the field %s belongs to an older history of this database; %s", dberr.Const(subject), dberr.Const(serverNewerAdvice)),
			dberr.Field(reasons.MetadataWatermarkCause, "server_newer"),
		)
	case historyServerOlder:
		return dberr.NewMsg(
			reasons.WatermarkInvalid,
			dberr.Sprintf("the field %s belongs to a newer history of this database", dberr.Const(subject)),
			dberr.Field(reasons.MetadataWatermarkCause, "server_older"),
		)
	default:
		return dberr.Internal(errors.New("unknown database history comparison outcome"))
	}
}

func decodeAfterStampForRequest(p *Processor, raw string) (ids.Stamp, error) {
	currentHistory, err := requireDatabaseID(p.router)
	if err != nil {
		return 0, err
	}
	parsed, err := stamp.Parse(raw)
	if err != nil {
		return 0, dberr.New(reasons.InvalidValue, "the field after_stamp is not a valid stamp token")
	}
	if err := checkHistoryRelation(compareHistory(parsed.DatabaseHistory(), currentHistory), "after_stamp", "drop the old stamp and send the request without it"); err != nil {
		return 0, err
	}
	st, err := p.router.VerifyStamp(parsed)
	if err != nil {
		return 0, err
	}
	if err := stamp.CheckAfterStampRange(st); err != nil {
		return 0, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field after_stamp timestamp %d is outside the supported range [%d, %d]", int64(st), int64(stamp.MinStamp), int64(stamp.MaxAfterStamp)))
	}
	return st, nil
}

func decodeWatermarkForRequest(p *Processor, tn tenant.Key, raw string, subject dberr.ConstMsg) (watermark.Token, error) {
	currentHistory, err := requireDatabaseID(p.router)
	if err != nil {
		return watermark.Token{}, err
	}
	tok, err := watermark.Decode(raw)
	if err != nil {
		return watermark.Token{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field %s is not a valid watermark token", dberr.Const(subject)))
	}
	// Compare identity before partition: a tenant type's internal ID only has
	// meaning inside its own history, so a cross-history token for the same
	// tenant must fail with WATERMARK_INVALID rather than INVALID_VALUE.
	if err := checkHistoryRelation(compareHistory(tok.DatabaseHistory, currentHistory), subject, "read again without the watermark"); err != nil {
		return watermark.Token{}, err
	}
	if tok.Partition != sharedrefs.RefTenant(tn) {
		return watermark.Token{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field %s does not match the partition of the request", dberr.Const(subject)))
	}
	return tok, nil
}

func enforceWatermark(ctx context.Context, p *Processor, targetID ids.ShardID, targetJournal Journal, tn tenant.Key, raw string, subject dberr.ConstMsg) (watermarkBarrier, watermark.Pos, error) {
	tok, err := decodeWatermarkForRequest(p, tn, raw, subject)
	if err != nil {
		return watermarkBarrier{}, watermark.Pos{}, err
	}
	if subject == "min_watermark" && testport.Enabled && testport.Defect(testport.DefectWatchSkipsMinWatermarkCatchUp) {
		return watermarkBarrier{}, tok.Pos, nil
	}
	metaVer, metaEpoch, err := metaCommittedState(ctx, p.router)
	if err != nil {
		return watermarkBarrier{}, watermark.Pos{}, err
	}
	subj := dberr.Const(subject)
	if tok.Pos.ShardMapEpoch > metaEpoch {
		return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the shard map epoch %d of %s exceeds the committed epoch %d", uint64(tok.Pos.ShardMapEpoch), subj, uint64(metaEpoch)))
	}
	if tok.Pos.CatalogVersion > metaVer {
		return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the requested %s %d exceeds the committed catalog version %d", subj, uint64(tok.Pos.CatalogVersion), uint64(metaVer)))
	}
	currentEpoch := p.router.ShardMapEpoch()
	committed, err := snapshots.ReadLSN(ctx, targetJournal)
	if err != nil {
		return watermarkBarrier{}, watermark.Pos{}, err
	}
	var minLSN logentry.LSN
	switch {
	case tok.Pos.ShardMapEpoch > currentEpoch:
		return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the shard map epoch %d of the node is behind epoch %d of %s; send the request again once the shard map updates", uint64(currentEpoch), uint64(tok.Pos.ShardMapEpoch), subj))
	case tok.Pos.ShardMapEpoch == currentEpoch:
		if tok.Pos.LSN > committed {
			return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the LSN %d of %s exceeds the committed LSN %d of the shard", uint64(tok.Pos.LSN), subj, uint64(committed)))
		}
		minLSN = tok.Pos.LSN
	default:
		// tok.Pos.ShardMapEpoch < currentEpoch: LSNs from an older epoch are
		// not comparable against the current epoch's LSN space.
	}
	refLSN, hasRef := tok.Pos.RefLSN.Get()
	catchShards := []ids.ShardID{targetID}
	if hasRef {
		if ta, isTenant := p.sharedRefs.TenantAccess(); isTenant {
			globalLSN, rerr := ta.Ref().ReadIndex(ctx)
			if rerr != nil {
				return watermarkBarrier{}, watermark.Pos{}, rerr
			}
			if refLSN > globalLSN {
				return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the reference LSN %d of %s exceeds the committed Global Shard LSN %d", uint64(refLSN), subj, uint64(globalLSN)))
			}
			if werr := ta.Ref().Wait(ctx, refLSN); werr != nil {
				return watermarkBarrier{}, watermark.Pos{}, werr
			}
			catchShards = append(catchShards, shardmap.GlobalID)
		} else {
			if refLSN > committed {
				return watermarkBarrier{}, watermark.Pos{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the reference LSN %d of %s exceeds the committed LSN %d of the shard", uint64(refLSN), subj, uint64(committed)))
			}
			minLSN = max(minLSN, refLSN)
		}
	}
	if err := p.router.CatchUpCatalogFor(ctx, logentry.LSN(tok.Pos.CatalogVersion), subject, catchShards...); err != nil {
		return watermarkBarrier{}, watermark.Pos{}, err
	}
	if hasRef {
		if ta, isTenant := p.sharedRefs.TenantAccess(); isTenant {
			if werr := ta.Ref().Wait(ctx, refLSN); werr != nil {
				return watermarkBarrier{}, watermark.Pos{}, werr
			}
		}
	}
	return watermarkBarrier{
		minLSN:    minLSN,
		minCatVer: logentry.LSN(tok.Pos.CatalogVersion),
		refLSN:    tok.Pos.RefLSN,
	}, tok.Pos, nil
}

func sharedHandleLSN(shared *snapshots.Handle) opt.Val[logentry.LSN] {
	if shared == nil {
		return opt.None[logentry.LSN]()
	}
	return opt.Some(shared.LSN())
}

func setBatchCandidateWatermark(p *Processor, b *batchRun, tn tenant.Key, s, shared *snapshots.Handle) error {
	if b.hasDDL {
		return nil
	}
	wm, err := encodeSnapshotWatermark(p.router, tn, s.LSN(), 0, sharedHandleLSN(shared), s.CatalogVersion())
	if err != nil {
		return err
	}
	b.watermark = wm
	if b.setWatermark != nil {
		b.setWatermark(wm)
	}
	return nil
}
