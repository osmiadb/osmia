package jobcheck

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type auxRowDelta struct {
	rawKey  string
	oldVals []history.Value
	newVals []history.Value
	rowID   uint64
	deleted bool
}

func wantRowsToAuxInput[T ~struct {
	rawKey  string
	oldVals []history.Value
	newVals []history.Value
	rowID   uint64
	deleted bool
}](in map[string]T) []auxRowDelta {
	out := make([]auxRowDelta, 0, len(in))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		v := in[k]
		out = append(out, auxRowDelta(v))
	}
	return out
}

func computeExpectedAuxDeltas(preKV map[string][]byte, tbl *catalog.Table, deltas []auxRowDelta) (map[string]opt.Val[[]byte], error) {
	out := map[string]opt.Val[[]byte]{}
	if len(deltas) == 0 {
		return out, nil
	}
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	type bmEdit struct {
		set   []uint16
		clear []uint16
	}
	bmEdits := map[string]*bmEdit{}
	addBit := func(key string, off uint16, set bool) {
		e := bmEdits[key]
		if e == nil {
			e = &bmEdit{}
			bmEdits[key] = e
		}
		if set {
			e.set = append(e.set, off)
		} else {
			e.clear = append(e.clear, off)
		}
	}

	for _, d := range deltas {
		_, kt, pkBytes, err := tablekey.DecodeTableRowPrefix([]byte(d.rawKey), tbl.TenantTypeID())
		if err != nil {
			return nil, err
		}
		if d.oldVals != nil {
			oldTyped, oerr := typedRowFromHistory(tbl, d.oldVals)
			if oerr != nil {
				return nil, oerr
			}
			oldUks, uerr := ct.UniqueKeys(oldTyped)
			if uerr != nil {
				return nil, uerr
			}
			for _, uk := range oldUks {
				out[string(uk)] = opt.None[[]byte]()
			}
			if d.rowID != 0 {
				if d.deleted {
					mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(d.rowID))
					if merr != nil {
						return nil, merr
					}
					out[string(mk)] = opt.None[[]byte]()
				}
				chunkID := tablekey.BitmapChunkID(ids.RowID(d.rowID))
				off := tablekey.BitmapChunkOffset(ids.RowID(d.rowID))
				for _, ix := range tbl.Indexes {
					spec, serr := codec.BitmapIndexByID(tbl, ix.ID)
					if serr != nil {
						return nil, serr
					}
					enc, eerr := spec.Encode(oldTyped)
					if eerr != nil {
						return nil, eerr
					}
					for _, fv := range enc.FwdVals {
						fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, ix.ID, kt, fv, chunkID)
						if ferr != nil {
							return nil, ferr
						}
						addBit(string(fk), off, false)
					}
					rk, rerr := tablekey.BitmapReverseKey(tbl.ID, ix.ID, kt, ids.RowID(d.rowID))
					if rerr != nil {
						return nil, rerr
					}
					if d.deleted || ix.Stage == catalog.StageDeleteOnly {
						out[string(rk)] = opt.None[[]byte]()
					}
				}
			}
		}
		if !d.deleted {
			newTyped, nerr := typedRowFromHistory(tbl, d.newVals)
			if nerr != nil {
				return nil, nerr
			}
			writeTbl := *tbl
			if len(tbl.Uniques) > 0 {
				var activeUniques []catalog.Unique
				for _, u := range tbl.Uniques {
					if u.Stage != catalog.StageDeleteOnly {
						activeUniques = append(activeUniques, u)
					}
				}
				writeTbl.Uniques = activeUniques
			}
			writeCT := codec.Table{TableRef: catalog.TableRef{Def: &writeTbl}}
			newUks, uerr := writeCT.UniqueKeys(newTyped)
			if uerr != nil {
				return nil, uerr
			}
			for _, uk := range newUks {
				ks := string(uk)
				// Preserve or write empty unique entry value matching existing entries.
				if _, existed := out[ks]; existed {
					delete(out, ks)
					continue
				}
				if _, inPre := preKV[ks]; !inPre {
					out[ks] = opt.Some([]byte(nil))
				}
			}
			if d.rowID != 0 {
				if d.oldVals == nil {
					mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(d.rowID))
					if merr != nil {
						return nil, merr
					}
					out[string(mk)] = opt.Some(bytes.Clone(pkBytes))
				}
				chunkID := tablekey.BitmapChunkID(ids.RowID(d.rowID))
				off := tablekey.BitmapChunkOffset(ids.RowID(d.rowID))
				for _, ix := range tbl.Indexes {
					if ix.Stage == catalog.StageDeleteOnly {
						continue
					}
					spec, serr := codec.BitmapIndexByID(tbl, ix.ID)
					if serr != nil {
						return nil, serr
					}
					enc, eerr := spec.Encode(newTyped)
					if eerr != nil {
						return nil, eerr
					}
					for _, fv := range enc.FwdVals {
						fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, ix.ID, kt, fv, chunkID)
						if ferr != nil {
							return nil, ferr
						}
						addBit(string(fk), off, true)
					}
					rk, rerr := tablekey.BitmapReverseKey(tbl.ID, ix.ID, kt, ids.RowID(d.rowID))
					if rerr != nil {
						return nil, rerr
					}
					if prev, inPre := preKV[string(rk)]; !inPre || !bytes.Equal(prev, enc.RevVal) {
						out[string(rk)] = opt.Some(bytes.Clone(enc.RevVal))
					} else {
						delete(out, string(rk))
					}
				}
			}
		}
	}
	for _, fk := range slices.Sorted(maps.Keys(bmEdits)) {
		e := bmEdits[fk]
		nextRaw, err := bitmap.ApplyChunk(preKV[fk], e.set, e.clear)
		if err != nil {
			return nil, err
		}
		if len(nextRaw) == 0 {
			if _, existed := preKV[fk]; existed {
				out[fk] = opt.None[[]byte]()
			}
			continue
		}
		if !bytes.Equal(preKV[fk], nextRaw) {
			out[fk] = opt.Some(nextRaw)
		}
	}
	return out, nil
}

func (dt *dmlTracker) compareStreamEmits(st *dmlShardState, lsn logentry.LSN, jid ids.JobID, kt keyspace.Tenant, wantEmits []sqlmodel.TTLEmittedEvent, actual []logentry.StreamAppend) {
	type normEmit struct {
		targetID ids.ObjectID
		cols     string
		ordKey   string
		hasOrd   bool
		headers  string
	}
	var want []normEmit
	for _, em := range wantEmits {
		_, tid, ok := catalog.OnDeleteEmitTargetID(em.Target)
		if !ok {
			continue
		}
		var cols []catalog.Column
		if s := st.streams[tid]; s != nil {
			cols = s.Schema.Columns
		} else if q := st.queues[tid]; q != nil {
			cols = q.Schema.Columns
		}
		var ord string
		hasOrd := false
		if ov, has := em.OrderingKey.Get(); has && ov.String != nil {
			ord, hasOrd = *ov.String, true
		}
		var hdrs string
		if hv, has := em.Headers.Get(); has && hv.Map != nil {
			hdrs, _ = checkcore.MapHeaders(*hv.Map)
		}
		want = append(want, normEmit{
			targetID: tid,
			cols:     checkcore.EventValuesText(cols, em.Row),
			ordKey:   ord,
			hasOrd:   hasOrd,
			headers:  hdrs,
		})
	}
	var got []normEmit
	for _, sa := range actual {
		tid := ids.ObjectID(sa.Stream)
		var cols []catalog.Column
		if s := st.streams[tid]; s != nil {
			cols = s.Schema.Columns
		} else if q := st.queues[tid]; q != nil {
			cols = q.Schema.Columns
		}
		for _, rawEv := range sa.Events {
			ev, err := logentry.DecodeStreamEvent(rawEv)
			if err != nil {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s wrote undecodable stream event on %d: %v", st.shard, lsn, jid, sa.Stream, err)
				continue
			}
			if kt.HasTenant() {
				evTnID, _ := kt.ID()
				if !ev.HasTenant || ev.TenantTypeID != kt.TypeID() || ev.Tenant != evTnID {
					dt.addViolation("JB-4", "shard %s LSN %d DML job %s emitted event on stream %d for wrong tenant", st.shard, lsn, jid, sa.Stream)
				}
			}
			vals, derr := checkcore.DecodeEventValues(cols, ev.Payload.Bytes())
			if derr != nil {
				dt.addViolation("JB-2", "shard %s LSN %d DML job %s event payload on stream %d failed to decode: %v", st.shard, lsn, jid, sa.Stream, derr)
				continue
			}
			hm := make(map[string]string, len(ev.Headers))
			for _, h := range ev.Headers {
				hm[h.Name] = h.Value.Raw()
			}
			got = append(got, normEmit{
				targetID: tid,
				cols:     checkcore.EventValuesText(cols, vals),
				ordKey:   ev.OrderingKey.Raw(),
				hasOrd:   ev.HasOrderingKey,
				headers:  checkcore.HeadersText(hm),
			})
		}
	}
	cmpEmit := func(a, b normEmit) int {
		return cmp.Or(
			cmp.Compare(a.targetID, b.targetID),
			strings.Compare(a.cols, b.cols),
			strings.Compare(a.ordKey, b.ordKey),
			strings.Compare(a.headers, b.headers),
		)
	}
	slices.SortFunc(want, cmpEmit)
	slices.SortFunc(got, cmpEmit)
	if len(want) != len(got) {
		dt.addViolation("JB-2", "shard %s LSN %d DML job %s emitted %d StreamAppend events, want %d", st.shard, lsn, jid, len(got), len(want))
		return
	}
	for i := range want {
		if want[i] != got[i] {
			dt.addViolation("JB-2", "shard %s LSN %d DML job %s StreamAppend[%d] mismatch: got stream=%d cols=%s ord=%q hdr=%q, want stream=%d cols=%s ord=%q hdr=%q",
				st.shard, lsn, jid, i,
				got[i].targetID, got[i].cols, got[i].ordKey, got[i].headers,
				want[i].targetID, want[i].cols, want[i].ordKey, want[i].headers)
		}
	}
}

func latestGlobalVersion(list []globalValVersion, refLSN opt.Val[logentry.LSN]) ([]byte, bool) {
	if len(list) == 0 {
		return nil, false
	}
	target, has := refLSN.Get()
	if !has {
		return list[len(list)-1].val.Get()
	}
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].lsn <= target {
			return list[i].val.Get()
		}
	}
	return nil, false
}

func (dt *dmlTracker) globalTableRowsAt(id ids.ObjectID, refLSN opt.Val[logentry.LSN]) map[string][]byte {
	hist := dt.globalRows[id]
	if len(hist) == 0 {
		return nil
	}
	out := make(map[string][]byte, len(hist))
	for _, k := range slices.Sorted(maps.Keys(hist)) {
		if v, ok := latestGlobalVersion(hist[k], refLSN); ok {
			out[k] = v
		}
	}
	return out
}

type globalCellLookup struct {
	cells  map[string][]globalValVersion
	refLSN opt.Val[logentry.LSN]
}

func (l globalCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := latestGlobalVersion(l.cells[string(key)], l.refLSN)
	return v, ok, nil
}

func (dt *dmlTracker) globalCellLookupAt(refLSN opt.Val[logentry.LSN]) codec.Lookup {
	return globalCellLookup{cells: dt.globalCells, refLSN: refLSN}
}

// checkCompleteness enforces JB-1 across all SUCCEEDED single-partition and
// cross-tenant DML jobs.
func (dt *dmlTracker) checkCompleteness() {
	for _, sid := range slices.Sorted(maps.Keys(dt.shards)) {
		st := dt.shards[sid]
		for _, jid := range slices.SortedFunc(maps.Keys(st.jobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
			sj := st.jobs[jid]
			if !sj.succeeded {
				continue
			}
			scope, err := tablekey.TableRowSpan(sj.srcTableID, sj.tenant.Scope())
			if err != nil {
				continue
			}
			dt.checkIntervalCover(sid, jid, scope.Start, scope.End, sj.intervals)
		}
	}
	for _, jid := range slices.SortedFunc(maps.Keys(dt.metaDML), func(a, b ids.JobID) int { return a.Compare(b) }) {
		mj := dt.metaDML[jid]
		if !mj.succeeded {
			continue
		}
		if _, isCross := mj.spec.Scope.(jobfmt.DMLCrossTenant); !isCross {
			continue
		}
		srcID := mj.spec.TargetTableID
		if s, ok := dmlSpecSourceID(mj.spec).Get(); ok {
			srcID = s
		}
		var tt ids.TenantTypeID
		for _, sid := range slices.Sorted(maps.Keys(dt.shards)) {
			if tbl := dt.shards[sid].tables[srcID]; tbl != nil && tbl.HasTenant() {
				tt = tbl.TenantTypeID()
				break
			}
		}
		if tt == ids.NoTenantType {
			continue
		}
		for _, sid := range dt.tenantShards() {
			owned := dt.ownedBuckets(sid)
			st := dt.shards[sid]
			var cs *dmlCrossShardState
			if st != nil {
				cs = st.cross[jid]
			}
			if cs == nil {
				if len(owned) > 0 {
					dt.addViolation("JB-1", "cross-tenant DML job %s SUCCEEDED with no progress on shard %s", jid, sid)
				}
				continue
			}
			covered := make([]bool, keyspace.BucketCount)
			for _, r := range cs.doneRanges {
				for b := int(r[0]); b <= int(r[1]) && b < keyspace.BucketCount; b++ {
					covered[b] = true
				}
			}
			for _, b := range owned {
				if !covered[b] {
					dt.addViolation("JB-1", "cross-tenant DML job %s SUCCEEDED before shard %s completed virtual bucket %d", jid, sid, b)
					break
				}
			}
			// Verify no overlapping intervals inside any bucket.
			for _, b := range slices.Sorted(maps.Keys(cs.byBucket)) {
				var all []keyInterval
				for _, entry := range cs.byBucket[b] {
					all = append(all, entry.intervals...)
				}
				slices.SortFunc(all, func(a, b keyInterval) int {
					return cmp.Or(bytes.Compare(a.start, b.start), bytes.Compare(a.end, b.end))
				})
				for i := 1; i < len(all); i++ {
					if bytes.Compare(all[i].start, all[i-1].end) < 0 {
						dt.addViolation("JB-1", "cross-tenant DML job %s on shard %s bucket %d has overlapping intervals [%x, %x) and [%x, %x)", jid, sid, b, all[i-1].start, all[i-1].end, all[i].start, all[i].end)
					}
				}
			}
		}
	}
}

func (dt *dmlTracker) checkIntervalCover(sid ids.ShardID, jid ids.JobID, scopeStart, scopeEnd []byte, ivs []keyInterval) {
	if len(ivs) == 0 {
		dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with no committed chunk interval covering [%x, %x)", sid, jid, scopeStart, scopeEnd)
		return
	}
	sorted := slices.Clone(ivs)
	slices.SortFunc(sorted, func(a, b keyInterval) int {
		return cmp.Or(bytes.Compare(a.start, b.start), bytes.Compare(a.end, b.end))
	})
	cursor := scopeStart
	for _, iv := range sorted {
		if c := bytes.Compare(iv.start, cursor); c > 0 {
			dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with uncovered gap [%x, %x)", sid, jid, cursor, iv.start)
			return
		} else if c < 0 {
			dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED with overlapping chunk interval [%x, %x) before %x", sid, jid, iv.start, iv.end, cursor)
			return
		}
		if bytes.Compare(iv.end, cursor) > 0 {
			cursor = iv.end
		}
	}
	if bytes.Compare(cursor, scopeEnd) < 0 {
		dt.addViolation("JB-1", "shard %s DML job %s SUCCEEDED before covering scope end [%x, %x)", sid, jid, cursor, scopeEnd)
	}
}

func (dt *dmlTracker) tenantShards() []ids.ShardID {
	if !dt.multiShard {
		return []ids.ShardID{shardmap.GlobalID}
	}
	var out []ids.ShardID
	for _, r := range dt.sm.Ranges {
		if r.ShardID != "" && r.ShardID != shardmap.MetaID && r.ShardID != shardmap.GlobalID && !slices.Contains(out, r.ShardID) {
			out = append(out, r.ShardID)
		}
	}
	slices.Sort(out)
	return out
}

func (dt *dmlTracker) ownedBuckets(sid ids.ShardID) []uint16 {
	if !dt.multiShard {
		out := make([]uint16, keyspace.BucketCount)
		for i := range out {
			out[i] = uint16(i)
		}
		return out
	}
	var out []uint16
	for _, r := range dt.sm.Ranges {
		if r.ShardID != sid {
			continue
		}
		for b := r.Start; b < r.End; b++ {
			out = append(out, b)
		}
	}
	return out
}
