//go:build osmiatest

package nodemetrics

import (
	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// EmittedInto returns the emitted event count recorded for id.
func (a *Aggregator) EmittedInto(id ids.ObjectID) uint64 { return a.emittedInto(id) }

// Counted returns the delivery counters recorded for Consumer or Queue id.
func (a *Aggregator) Counted(id catalog.ObjectID) adjudicator.ConsumerCounts { return a.counted(id) }

// OutboxOf returns delivered and cloned discarded counts for shardID.
func (a *Aggregator) OutboxOf(shardID ids.ShardID) (delivered uint64, discarded map[string]uint64) {
	return a.outboxOf(shardID)
}

// ConsumerCountLen returns the number of Consumer IDs tracked in memory.
func (a *Aggregator) ConsumerCountLen() int { return a.consumerCountLen() }

// EmittedLen returns the number of Stream or Queue IDs tracked in memory.
func (a *Aggregator) EmittedLen() int { return a.emittedLen() }
