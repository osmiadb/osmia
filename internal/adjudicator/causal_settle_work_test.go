package adjudicator

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

const retiredCompletedTag byte = 0x26

func TestWorkCausalSettleFlatAcrossPriorAcks(t *testing.T) {
	sizes := workmeter.Sizes{Small: 50, Large: 500}
	for _, tc := range []struct {
		name    string
		isQueue bool
	}{
		{name: "consumer", isQueue: false},
		{name: "queue", isQueue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, muts uint64
			run := func(n int) (kvReads, mutCount uint64) {
				c := testConsumer(10, 1)
				c.Start = ConsumerStartEarliest
				c.IsQueue = tc.isQueue
				c.MaxInflightPerTenant = 16
				c.MaxInflight = 16
				e := newConsumerEnv(newTestSet().add(c))
				const batch = 10
				for done := 0; done < n; {
					k := min(batch, n-done)
					emits := make([]commitrequest.StreamOp, k)
					for i := range k {
						emits[i] = e.event(1, "acme", "")
					}
					e.mustCommit(t, emits...)
					if !tc.isQueue && done == 0 {
						e.backfillAll(t, c)
					}
					ds := e.deliverAll(t, c, k, 10)
					if len(ds) != k {
						t.Fatalf("prior round delivered %d, want %d", len(ds), k)
					}
					acks := make([]commitrequest.StreamOp, k)
					for i, d := range ds {
						acks[i] = settleOf(t, c, d, commitrequest.SettleAck, "")
					}
					e.mustCommit(t, acks...)
					done += k
				}

				e.mustCommit(t, e.event(1, "acme", ""))
				ds := e.deliverAll(t, c, 1, 10)
				if len(ds) != 1 {
					t.Fatalf("measured round delivered %d, want 1", len(ds))
				}
				ack := settleOf(t, c, ds[0], commitrequest.SettleAck, "")
				emit := e.event(2, "acme", "")
				emit.Event.CausedBy = [][16]byte{ack.EventID}

				var ans Answer
				kvReads = countKVReads(e, func() {
					ans = e.mustCommit(t, ack, emit)
				})
				e.j.mu.Lock()
				raw := e.j.entries[ans.LSN]
				e.j.mu.Unlock()
				entry, err := logentry.DecodeEntry(ans.LSN, raw)
				if err != nil {
					t.Fatalf("DecodeEntry(%d): %v", ans.LSN, err)
				}
				var gotCausedBy [][16]byte
				foundEmit := false
				for _, m := range entry.Mutations {
					switch m := m.(type) {
					case logentry.TablePut:
						if len(m.Key) > 0 && m.Key[0] == retiredCompletedTag {
							t.Fatalf("unexpected 0x26 TablePut mutation: %x", m.Key)
						}
					case logentry.TableDelete:
						if len(m.Key) > 0 && m.Key[0] == retiredCompletedTag {
							t.Fatalf("unexpected 0x26 TableDelete mutation: %x", m.Key)
						}
					case logentry.TableDeleteRange:
						if (len(m.Lower) > 0 && m.Lower[0] == retiredCompletedTag) || (len(m.Upper) > 0 && m.Upper[0] == retiredCompletedTag) {
							t.Fatalf("unexpected 0x26 TableDeleteRange mutation: [%x, %x)", m.Lower, m.Upper)
						}
					case logentry.StreamAppend:
						if m.Stream == 2 {
							for _, rawEv := range m.Events {
								ev, err := logentry.DecodeStreamEvent(rawEv)
								if err != nil {
									t.Fatalf("DecodeStreamEvent: %v", err)
								}
								gotCausedBy = ev.CausedBy
								foundEmit = true
							}
						}
					}
				}
				if !foundEmit {
					t.Fatal("committed entry missing StreamAppend for stream 2")
				}
				if !slices.Equal(gotCausedBy, [][16]byte{ack.EventID}) {
					t.Fatalf("committed _caused_by = %x, want [%x]", gotCausedBy, ack.EventID)
				}
				return kvReads, uint64(len(entry.Mutations))
			}

			workmeter.Check(t, tc.name+" ACK+EMIT KV reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				reads, muts = run(n)
				return reads
			})
			workmeter.Check(t, tc.name+" ACK+EMIT mutation count", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, muts = run(n)
				return muts
			})
		})
	}
}
