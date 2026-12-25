package txmodel

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// jobExpect tracks the job (0x06) records that the DROP TABLE CASCADE
// statements of a single BatchRun mark KILLED: the entry has a KILLED put for
// each of them, and no other write of a job key.
//
//exhaustruct:enforce
type jobExpect struct {
	// killed is in the order of the statements, without duplicates: a batch
	// drops a table once.
	killed []ids.JobID
}

func newJobExpect() jobExpect {
	return jobExpect{killed: nil}
}

func (e *jobExpect) expectDropTable(t *catalog.Table) {
	if t == nil {
		return
	}
	for _, p := range t.PendingDDL {
		e.killed = append(e.killed, p.DDLHeader().JobID)
	}
}

func (e *jobExpect) check(jobs []logentry.Mutation, add func(invariant, format string, args ...any)) {
	put := map[ids.JobID]bool{}
	for _, m := range jobs {
		switch m := m.(type) {
		case logentry.TablePut:
			jid, err := keyspace.DecodeJobKey(m.Key)
			if err != nil {
				add("TX-2", "writes invalid job key %x", m.Key)
				continue
			}
			if !slices.Contains(e.killed, jid) {
				add("TX-2", "writes the job key %x, which no statement of the batch writes", m.Key)
				continue
			}
			rec, err := jobfmt.DecodeJobRecord(m.Value)
			if err != nil {
				add("TX-2", "writes invalid job record for %x: %v", m.Key, err)
				continue
			}
			if rec.State() != jobfmt.JobStateKilled {
				add("TX-2", "writes job %x in state %s, want KILLED", m.Key, rec.State())
				continue
			}
			put[jid] = true
		case logentry.TableDelete:
			add("TX-2", "deletes the job key %x, which no statement of the batch deletes", m.Key)
		default:
			add("TX-2", "mutates job key with unexpected mutation %T", m)
		}
	}
	for _, jid := range e.killed {
		if !put[jid] {
			add("TX-2", "does not write the job key %x as KILLED, which DROP TABLE CASCADE ends", keyspace.JobKey(jid))
		}
	}
}
