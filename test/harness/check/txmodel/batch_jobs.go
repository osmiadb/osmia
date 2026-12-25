package txmodel

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// jobExpect tracks job (0x06) records that DROP TABLE CASCADE may mark KILLED
// within a single BatchRun.
//
//exhaustruct:enforce
type jobExpect struct {
	allowedKilled map[ids.JobID]bool
}

func newJobExpect() jobExpect {
	return jobExpect{allowedKilled: map[ids.JobID]bool{}}
}

func (e *jobExpect) allowDropTable(t *catalog.Table) {
	if t == nil {
		return
	}
	for _, p := range t.PendingDDL {
		e.allowedKilled[p.DDLHeader().JobID] = true
	}
}

func (e *jobExpect) check(jobs []logentry.Mutation, add func(invariant, format string, args ...any)) {
	for _, m := range jobs {
		switch m := m.(type) {
		case logentry.TablePut:
			jid, err := keyspace.DecodeJobKey(m.Key)
			if err != nil {
				add("TX-2", "writes invalid job key %x", m.Key)
				continue
			}
			if !e.allowedKilled[jid] {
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
			}
		case logentry.TableDelete:
			add("TX-2", "deletes the job key %x, which no statement of the batch deletes", m.Key)
		default:
			add("TX-2", "mutates job key with unexpected mutation %T", m)
		}
	}
}
