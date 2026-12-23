// Package quiescecheck verifies OP-4 over committed entries: while a shard's
// applied control_state has background_paused set, no autonomous entry
// (ScheduleFire, ConsumerDeliver, ConsumerExpire, StreamPromote, StreamExpire,
// or OutboxDeliver) commits, while client operations, catalog sync, physical
// retirement, and valid settlements or extensions on INFLIGHT deliveries keep
// working.
package quiescecheck

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by quiescecheck so root test/harness/check adds no mutable
// package variables.
const (
	SceneBackgroundPaused     = "background_paused"
	SceneBackgroundResumed    = "background_resumed"
	SceneBackgroundQuiesceCLI = "background_quiesce_flag"
)

// SceneNames lists the OP-4 scenes tracked by quiescecheck.
var SceneNames = []string{
	SceneBackgroundPaused,
	SceneBackgroundResumed,
	SceneBackgroundQuiesceCLI,
}

type receiptKey struct {
	eventID [16]byte
	token   uint64
}

type evConsumerKey struct {
	consumer ids.ObjectID
	eventID  [16]byte
}

// Checker tracks per-shard background_paused state and delivery/settlement
// identities across committed entries to detect autonomous OP-4 violations.
type Checker struct {
	paused         map[ids.ShardID]bool
	prevDelivering map[receiptKey]bool
	activeToken    map[evConsumerKey]uint64
	settleReceipts map[receiptKey]bool
}

// NewChecker creates a Checker seeded with lone settlement receipts recorded
// in consumes so valid NAK, DEFER, and TERM settlements during background pause
// are never misclassified as ConsumerExpire.
func NewChecker(consumes []history.ConsumeRecord) *Checker {
	settles := map[receiptKey]bool{}
	for _, rc := range consumes {
		if rc.Kind != history.ConsumeSettle || rc.Settle == nil {
			continue
		}
		for _, a := range rc.Settle.Actions {
			r, err := streamkey.DecodeReceipt(a.Receipt)
			if err != nil || r.Kind != streamkey.ReceiptDelivery {
				continue
			}
			settles[receiptKey{eventID: r.EventID, token: r.Token.Raw()}] = true
		}
	}
	return &Checker{
		paused:         map[ids.ShardID]bool{},
		prevDelivering: map[receiptKey]bool{},
		activeToken:    map[evConsumerKey]uint64{},
		settleReceipts: settles,
	}
}

// Apply inspects one committed entry on shard. clientOp is true when the entry
// belongs to a recorded client batch or interactive transaction.
func (c *Checker) Apply(findings *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry, clientOp bool) error {
	nextPaused := c.paused[shard]
	hasControl := false
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				st, err := catalog.DecodeControlState(m.Value)
				if err != nil {
					return err
				}
				nextPaused, hasControl = st.BackgroundPaused, true
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				nextPaused, hasControl = false, true
			}
		}
	}
	if hasControl && findings != nil {
		switch {
		case !c.paused[shard] && nextPaused:
			findings.RecordScene(SceneBackgroundPaused, 1)
		case c.paused[shard] && !nextPaused:
			findings.RecordScene(SceneBackgroundResumed, 1)
		}
	}
	c.paused[shard] = nextPaused

	var (
		newDeliveries []receiptKey
		newTokens     []struct {
			k   evConsumerKey
			tok uint64
		}
		schedFire     bool
		outboxDeliver bool
		delivered     bool
		expired       bool
		schedDel      bool
		visPut        bool
		visDel        bool
		pendPut       bool
		pendDel       bool
	)

	checkAuto := nextPaused && !clientOp && e.CatalogVersion == 0

	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.StreamAppend:
			if !checkAuto {
				continue
			}
			for _, raw := range m.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil {
					return err
				}
				if ev.HasTick && ev.Trigger == logentry.TickCron {
					schedFire = true
					break
				}
			}
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(m.Key, keys.ScheduleState.Tag()):
				if checkAuto {
					schedFire = true
				}
			case bytes.HasPrefix(m.Key, keys.InboxDedup.Tag()):
				if checkAuto {
					if dk, err := outboxkey.DecodeInboxDedupKey(m.Key); err == nil && !dk.Cutoff {
						outboxDeliver = true
					}
				}
			case bytes.HasPrefix(m.Key, keys.StreamEvent.Tag()):
				if checkAuto {
					if _, _, _, err := streamkey.DecodeStreamBySeqKey(m.Key); err == nil {
						visPut = true
					}
				}
			case bytes.HasPrefix(m.Key, keys.ConsumerState.Tag()):
				if cid, _, _, evID, err := consumerkey.DecodeConsumerInflightKey(m.Key); err == nil {
					inf, derr := consumerkey.DecodeConsumerInflight(m.Value)
					if derr != nil {
						continue
					}
					rk := receiptKey{eventID: evID, token: inf.Token}
					if inf.Delivering() {
						if checkAuto && !c.prevDelivering[rk] {
							delivered = true
						}
						newDeliveries = append(newDeliveries, rk)
						newTokens = append(newTokens, struct {
							k   evConsumerKey
							tok uint64
						}{k: evConsumerKey{consumer: cid, eventID: evID}, tok: inf.Token})
					} else if checkAuto && inf.State == consumerkey.StateRetryWaiting && !c.settleReceipts[rk] {
						expired = true
					}
					continue
				}
				if !checkAuto {
					continue
				}
				if cid, _, _, evID, err := consumerkey.DecodeConsumerDLQKey(m.Key); err == nil {
					tok := c.activeToken[evConsumerKey{consumer: cid, eventID: evID}]
					if !c.settleReceipts[receiptKey{eventID: evID, token: tok}] {
						expired = true
					}
					continue
				}
				if _, _, _, _, _, err := consumerkey.DecodeConsumerPendingKey(m.Key); err == nil {
					pendPut = true
				}
			}
		case logentry.TableDelete:
			if !checkAuto {
				continue
			}
			switch {
			case bytes.HasPrefix(m.Key, keys.ScheduleState.Tag()):
				schedFire = true
			case bytes.HasPrefix(m.Key, keys.StreamEvent.Tag()):
				if _, _, _, err := streamkey.DecodeStreamSchedByIDKey(m.Key); err == nil {
					schedDel = true
				} else if _, _, _, err := streamkey.DecodeStreamBySeqKey(m.Key); err == nil {
					visDel = true
				} else if _, _, _, _, err := streamkey.DecodeStreamByVisibleAtKey(m.Key); err == nil {
					visDel = true
				}
			case bytes.HasPrefix(m.Key, keys.ConsumerState.Tag()):
				if _, _, _, _, err := consumerkey.DecodeConsumerDLQKey(m.Key); err == nil {
					expired = true
				} else if _, _, _, _, _, err := consumerkey.DecodeConsumerPendingKey(m.Key); err == nil {
					pendDel = true
				}
			}
		}
	}

	if checkAuto && findings != nil {
		if schedFire {
			findings.AddViolation("OP-4", "shard %s LSN %d committed ScheduleFire while background_paused is true", shard, lsn)
		}
		if outboxDeliver {
			findings.AddViolation("OP-4", "shard %s LSN %d committed OutboxDeliver while background_paused is true", shard, lsn)
		}
		if delivered {
			findings.AddViolation("OP-4", "shard %s LSN %d committed ConsumerDeliver while background_paused is true", shard, lsn)
		}
		if expired {
			findings.AddViolation("OP-4", "shard %s LSN %d committed ConsumerExpire while background_paused is true", shard, lsn)
		}
		if schedDel && (visPut || pendPut) {
			findings.AddViolation("OP-4", "shard %s LSN %d committed StreamPromote while background_paused is true", shard, lsn)
		}
		if visDel || (pendDel && !delivered) {
			findings.AddViolation("OP-4", "shard %s LSN %d committed StreamExpire while background_paused is true", shard, lsn)
		}
	}

	for _, rk := range newDeliveries {
		c.prevDelivering[rk] = true
	}
	for _, nt := range newTokens {
		c.activeToken[nt.k] = nt.tok
	}
	return nil
}
