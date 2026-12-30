package clockcheck

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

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
