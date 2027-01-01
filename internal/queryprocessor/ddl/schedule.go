package ddl

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A Schedule counts the instants of its cron expression after its anchor,
// the commit time of the statement that set its rule: the CREATE SCHEDULE,
// or the last ALTER SCHEDULE that changed cron or time_zone. Each of them
// writes the pending anchor catalog.PendingCommitTime, which the commit sets
// to its commit time, so no instant before the commit fires from the new
// rule. A later statement of the same transaction reads the pending anchor,
// and an ALTER SCHEDULE that keeps the rule keeps it, and so the time of the
// commit. Nothing depends on a Schedule. Its ticks and its state are on the
// Global Shard, and the removal of the definition removes them there.

// CreateSchedule writes the definition of the new Schedule s, with the
// anchor at the commit and not paused, and its name name in the namespace
// ns. full is the name of s with its namespace.
func CreateSchedule(tx Txn, ns catalog.ObjectID, name, full string, s *catalog.Schedule) error {
	s = s.Clone()
	s.PausedAt, s.Anchor = opt.None[ids.EpochMicros](), catalog.PendingCommitTime()
	target, err := catalog.EncodeNameTarget(s.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, s, full); err != nil {
		return err
	}
	return tx.Put(catalog.NameKey(ns, name), target)
}

// AlterSchedule writes s, the new settings of the Schedule full, which
// exists. The Schedule keeps whether it is paused and its paused time. It
// keeps its anchor when s has the cron expression and the time zone that it
// has, and gets the anchor at the commit otherwise.
func AlterSchedule(tx Txn, full string, s *catalog.Schedule) error {
	old, err := scheduleDef(tx, s.ID)
	if err != nil {
		return err
	}
	s = s.Clone()
	s.PausedAt, s.Anchor = old.PausedAt, old.Anchor
	if s.Cron != old.Cron || s.TimeZone != old.TimeZone {
		s.Anchor = catalog.PendingCommitTime()
	}
	return putDefinition(tx, s, full)
}

// DropSchedule removes the name name of the Schedule id in the namespace
// ns (named schema), its definition, and any grants on it.
func DropSchedule(tx Txn, ns catalog.ObjectID, schema, name string, id catalog.ObjectID) error {
	if _, err := scheduleDef(tx, id); err != nil {
		return err
	}
	if err := deleteObjectGrants(tx, catalog.KindSchedule, schema, name); err != nil {
		return err
	}
	if err := tx.Delete(catalog.NameKey(ns, name)); err != nil {
		return err
	}
	return tx.Delete(catalog.DescriptorKey(id))
}

// scheduleDef returns the definition of the Schedule id, which exists.
func scheduleDef(tx Txn, id catalog.ObjectID) (*catalog.Schedule, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	s, ok := d.(*catalog.Schedule)
	if !found || !ok {
		return nil, fmt.Errorf("the schedule %d has no definition of a schedule", id)
	}
	return s, nil
}
