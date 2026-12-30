package check

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestCheckRemovedKeysStreamFalsification(t *testing.T) {
	encode := func(t *testing.T, lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		t.Helper()
		b, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(time.Unix(int64(lsn), 0)), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return history.Commit{LSN: lsn, Data: b}
	}
	assertTX2 := func(t *testing.T, vs []history.Violation, word string) {
		t.Helper()
		for _, v := range vs {
			if v.Invariant == "TX-2" && v.Check == history.CheckNameHistory && strings.Contains(v.Message, word) {
				return
			}
		}
		t.Errorf("CheckRemovedKeys reported %v, want TX-2 mentioning %q", vs, word)
	}

	const streamID = logentry.StreamID(30)
	evKey, err := streamkey.StreamBySeqKey(ids.ObjectID(uint64(streamID)), keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("dropped Stream and StreamDelete drop/range", func(t *testing.T) {
		commitsDrop := []history.Commit{encode(t, 1, logentry.TableDelete{Key: catalog.DescriptorKey(catalog.ObjectID(streamID))})}
		mDrop := history.Model{
			Tables: map[string]string{
				string(evKey): "x",
				string(streamkey.StreamShardStatsKey(ids.ObjectID(uint64(streamID)))): "x",
				string(streamkey.StreamEndKey(ids.ObjectID(uint64(streamID)))):        "x",
			},
			Streams: map[logentry.StreamID][]history.StreamEvent{streamID: {{Pos: 0, Data: "x"}}},
		}
		vs := CheckRemovedKeys(commitsDrop, State{LSN: 1}, mDrop)
		assertTX2(t, vs, "has stream 30 in the stream layer")
		assertTX2(t, vs, "of the stream 30")

		commitsSDrop := []history.Commit{encode(t, 1, logentry.StreamDelete{Stream: streamID, Drop: true})}
		assertTX2(t, CheckRemovedKeys(commitsSDrop, State{LSN: 1}, history.Model{Streams: map[logentry.StreamID][]history.StreamEvent{streamID: {{Pos: 0, Data: "x"}}}}), "StreamDelete(drop)")

		commitsSRange := []history.Commit{encode(t, 1, logentry.StreamDelete{Stream: streamID, Ranges: []logentry.StreamPosRange{{Start: 2, End: 5}}})}
		mKeep := history.Model{Streams: map[logentry.StreamID][]history.StreamEvent{streamID: {{Pos: 1, Data: "x"}, {Pos: 5, Data: "y"}}}}
		if vs := CheckRemovedKeys(commitsSRange, State{LSN: 1}, mKeep); len(vs) != 0 {
			t.Fatalf("StreamDelete [2,5) reported %v on positions 1 and 5, want none", vs)
		}
		mGone := history.Model{Streams: map[logentry.StreamID][]history.StreamEvent{streamID: {{Pos: 3, Data: "x"}}}}
		assertTX2(t, CheckRemovedKeys(commitsSRange, State{LSN: 1}, mGone), "position 3")
	})
}
