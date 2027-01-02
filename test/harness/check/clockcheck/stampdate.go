package clockcheck

import (
	"bytes"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type stampVerifier func(stamp.Identity, stamp.Parsed) (ids.Stamp, error)

// checkStampAndDate enforces Rule 1 on every committed entry of one shard:
//   - raw protobuf date_micros is present only when it differs from stamp;
//   - stamps strictly increase with LSN;
//   - entry date is never after its stamp;
//   - when harness clock lives are provided, entry date matches a reachable
//     harness-set (or real) clock time plus elapsed time.
func checkStampAndDate(m *clockModel, shard ids.ShardID, entries []decodedShardEntry, ops []history.Op, f *checkcore.Findings) {
	var prevStamp ids.Stamp
	var prevLSN logentry.LSN
	for _, de := range entries {
		e := de.entry
		if msg, ok := unmarshalRawEntry(de.commit.Data); ok && msg.DateMicros != nil {
			rawStamp := ids.StampOf(msg.LeaderTime.AsTime()).EpochMicros()
			if ids.EpochMicros(*msg.DateMicros) == rawStamp {
				f.AddViolation("TX-7", "shard %q entry at LSN %d carries date_micros %d equal to its stamp %d", shard, de.commit.LSN, *msg.DateMicros, rawStamp)
			}
		}
		if prevLSN != 0 && e.LeaderTime <= prevStamp {
			f.AddViolation("TX-7", "shard %q entry at LSN %d has stamp %d, which is not after stamp %d of LSN %d", shard, de.commit.LSN, e.LeaderTime, prevStamp, prevLSN)
		}
		prevStamp, prevLSN = e.LeaderTime, de.commit.LSN

		date := e.EntryDate()
		stampMicros := e.LeaderTime.EpochMicros()
		if date > stampMicros {
			f.AddViolation("TX-7", "shard %q entry at LSN %d has date %d after its stamp %d", shard, de.commit.LSN, date, stampMicros)
		}
		if !m.validDate(de.win, date) {
			f.AddViolation("TX-7", "shard %q entry at LSN %d has date %d (%s) outside every reachable harness clock interval (%s)", shard, de.commit.LSN, date, date.Time().UTC().Format(time.RFC3339Nano), m.formatWindow(shard, de.win, ops, de.opCands))
		}
	}
}

func unmarshalRawEntry(data []byte) (*internalv1.Entry, bool) {
	var msg internalv1.Entry
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return nil, false
	}
	if msg.LeaderTime == nil || msg.LeaderTime.CheckValid() != nil {
		return nil, false
	}
	return &msg, true
}

// extractMetaIdentity scans Meta's committed entries in LSN order for the
// active database_id (0x24) and stamp_signing_key (0x2d) pair. It returns None
// without a violation when Meta commits are absent or contain no 0x2d key.
func extractMetaIdentity(metaEntries []decodedShardEntry, f *checkcore.Findings) opt.Val[stamp.Identity] {
	dbIDKey := keyspace.DatabaseIdKey()
	sigKey := keyspace.StampSigningKeyKey()
	var (
		idRaw, sigRaw     []byte
		idFound, sigFound bool
	)
	for _, de := range metaEntries {
		for _, mut := range de.entry.Mutations {
			switch m := mut.(type) {
			case logentry.TablePut:
				if bytes.Equal(m.Key, dbIDKey) {
					idRaw, idFound = m.Value, true
				} else if bytes.Equal(m.Key, sigKey) {
					sigRaw, sigFound = m.Value, true
				}
			case logentry.TableDelete:
				if bytes.Equal(m.Key, dbIDKey) {
					idRaw, idFound = nil, false
				} else if bytes.Equal(m.Key, sigKey) {
					sigRaw, sigFound = nil, false
				}
			case logentry.TableDeleteRange:
				if bytes.Compare(dbIDKey, m.Lower) >= 0 && bytes.Compare(dbIDKey, m.Upper) < 0 {
					idRaw, idFound = nil, false
				}
				if bytes.Compare(sigKey, m.Lower) >= 0 && bytes.Compare(sigKey, m.Upper) < 0 {
					sigRaw, sigFound = nil, false
				}
			}
		}
	}
	if !sigFound {
		return opt.None[stamp.Identity]()
	}
	ident, err := stamp.DecodeIdentityPair(idRaw, idFound, sigRaw, sigFound)
	if err != nil {
		f.AddViolation("TX-7", "meta stamp identity is invalid: %v", err)
		return opt.None[stamp.Identity]()
	}
	return ident
}

// checkSignedStamps verifies signed response stamps and cross-shard
// after_stamp < commit_stamp ordering under TX-7 in O(|Ops| + |Commits|) time.
// An invalid after_stamp of a send that was answered OK is a violation, except
// on a replayed answer and on a rollback, whose token the server does not read.
func checkSignedStamps(shardIDs []ids.ShardID, decoded map[ids.ShardID][]decodedShardEntry, ops []history.Op, metaIdent stamp.Identity, verify stampVerifier, f *checkcore.Findings) {
	opRespStamp := make([]opt.Val[ids.Stamp], len(ops))
	opAfterStamp := make([]opt.Val[ids.Stamp], len(ops))
	opBadAfter := make([]error, len(ops))
	reportedBadAfter := make([]bool, len(ops))

	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		type reqStampInfo struct {
			checkResp bool
			after     opt.Val[string]
		}
		info := op.Request.Match(history.RequestBodyCases[reqStampInfo]{
			ExecuteTx: func(b history.ExecuteTxRequest) reqStampInfo {
				return reqStampInfo{
					checkResp: !isCatalogDDLRequest(op.Request, b),
					after:     b.AfterStamp,
				}
			},
			Query: func(history.QueryRequest) reqStampInfo {
				return reqStampInfo{checkResp: true}
			},
			Transaction: func(b history.TransactionRequest) reqStampInfo {
				return reqStampInfo{
					checkResp: true,
					after:     b.AfterStamp,
				}
			},
			Control: func(history.ControlRequest) reqStampInfo {
				return reqStampInfo{}
			},
		})
		if info.checkResp && op.Outcome == history.OK && op.Response != nil && op.Finish != history.FinishRollback {
			raw, ok := op.Response.Stamp.Get()
			if !ok || raw == "" {
				f.AddViolation("TX-7", "operation %d (%s) returned OK without a response stamp", op.ID, op.Request.Method())
			} else if st, err := parseAndVerifyStamp(raw, metaIdent, verify); err != nil {
				f.AddViolation("TX-7", "operation %d (%s) has invalid response stamp: %v", op.ID, op.Request.Method(), err)
			} else {
				opRespStamp[i] = opt.Some(st)
			}
		}
		if raw, ok := info.after.Get(); ok && raw != "" && op.Outcome != history.Fail {
			st, err := parseAndVerifyStamp(raw, metaIdent, verify)
			if err != nil {
				opBadAfter[i] = err
				replayed := op.Response != nil && op.Response.Replayed
				if op.Outcome == history.OK && !replayed && op.Finish != history.FinishRollback {
					reportedBadAfter[i] = true
					f.AddViolation("TX-7", "operation %d (%s) has invalid after_stamp: %v", op.ID, op.Request.Method(), err)
				}
			} else {
				opAfterStamp[i] = opt.Some(st)
			}
		}
	}

	attrCount := make([]int, len(ops))
	for _, sid := range shardIDs {
		for _, de := range decoded[sid] {
			for _, idx := range de.opCands {
				if idx >= 0 && idx < len(ops) {
					attrCount[idx]++
				}
			}
		}
	}

	for _, sid := range shardIDs {
		for _, de := range decoded[sid] {
			if len(de.opCands) == 1 {
				idx := de.opCands[0]
				if idx >= 0 && idx < len(ops) && attrCount[idx] == 1 {
					op := ops[idx]
					if op.Outcome == history.OK && op.Response != nil && !op.Response.Replayed {
						if respStamp, ok := opRespStamp[idx].Get(); ok && respStamp != de.entry.LeaderTime {
							f.AddViolation("TX-7", "shard %q entry at LSN %d has stamp %d, which does not match response stamp %d of operation %d", de.shard, de.commit.LSN, de.entry.LeaderTime, respStamp, op.ID)
						}
					}
				}
			}
			checkAfterStamp(de, ops, opAfterStamp, opBadAfter, reportedBadAfter, f)
		}
	}
}

// checkAfterStamp reports the entry de when none of its candidate sends
// explains it. A candidate explains de when its after_stamp is not invalid and
// de is after it, if it has one. A candidate outside ops is unknown, and
// explains de.
func checkAfterStamp(de decodedShardEntry, ops []history.Op, opAfterStamp []opt.Val[ids.Stamp], opBadAfter []error, reportedBadAfter []bool, f *checkcore.Findings) {
	if len(de.opCands) == 0 {
		return
	}
	minAfter := opt.None[ids.Stamp]()
	for _, idx := range de.opCands {
		if idx < 0 || idx >= len(ops) {
			return
		}
		if opBadAfter[idx] != nil {
			continue
		}
		after, ok := opAfterStamp[idx].Get()
		if !ok || de.entry.LeaderTime > after {
			return
		}
		if least, has := minAfter.Get(); !has || after < least {
			minAfter = opt.Some(after)
		}
	}
	if least, ok := minAfter.Get(); ok {
		f.AddViolation("TX-7", "shard %q entry at LSN %d has stamp %d, which is not after after_stamp %d", de.shard, de.commit.LSN, de.entry.LeaderTime, least)
		return
	}
	for _, idx := range de.opCands {
		if !reportedBadAfter[idx] {
			reportedBadAfter[idx] = true
			f.AddViolation("TX-7", "operation %d (%s) has invalid after_stamp: %v", ops[idx].ID, ops[idx].Request.Method(), opBadAfter[idx])
		}
	}
}

func parseAndVerifyStamp(raw string, metaIdent stamp.Identity, verify stampVerifier) (ids.Stamp, error) {
	parsed, err := stamp.Parse(raw)
	if err != nil {
		return 0, err
	}
	return verify(metaIdent, parsed)
}

func isCatalogDDLRequest(req *history.Request, ex history.ExecuteTxRequest) bool {
	if tn, ok := req.Tenant.Get(); ok && tn != "" {
		return false
	}
	if len(ex.Steps) == 0 {
		return false
	}
	return isCatalogSQL(ex.Steps[0].SQL)
}

func isCatalogSQL(sql string) bool {
	var w0, w1 string
	i := 0
	for w := range strings.FieldsSeq(sql) {
		switch i {
		case 0:
			w0 = strings.ToUpper(w)
		case 1:
			w1 = strings.ToUpper(w)
		}
		i++
		if i == 2 {
			break
		}
	}
	if i < 2 || (w0 == "ALTER" && w1 == "CLUSTER") {
		return false
	}
	switch w0 {
	case "CREATE", "ALTER", "DROP", "GRANT", "REVOKE":
		return true
	}
	return false
}
