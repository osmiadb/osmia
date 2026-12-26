package txmodel

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// jobExpect tracks the Meta job (0x06), table_job_lease (0x29) point-delete,
// and job_data (0x2b) payload-delete mutations authorized by the DROP TABLE
// CASCADE statements of a single BatchRun. Client statements never authorize
// tenant_job (0x28) or active_dml_job (0x2a) mutations.
//
//exhaustruct:enforce
type jobExpect struct {
	// killed is in the order of the statements, without duplicates: a batch
	// drops a table once.
	killed        []ids.JobID
	killedDML     []ids.JobID
	droppedTables []ids.ObjectID
	leaseDeletes  []string
}

func newJobExpect() jobExpect {
	return jobExpect{killed: nil, killedDML: nil, droppedTables: nil, leaseDeletes: nil}
}

func (e *jobExpect) expectDropTable(t *catalog.Table, liveLeases map[string]bool) {
	if t == nil {
		return
	}
	e.droppedTables = append(e.droppedTables, t.ID)
	for _, lk := range slices.Sorted(maps.Keys(liveLeases)) {
		if !slices.Contains(e.leaseDeletes, lk) {
			e.leaseDeletes = append(e.leaseDeletes, lk)
		}
	}
	for _, p := range t.PendingDDL {
		if p == nil {
			continue
		}
		e.killed = append(e.killed, p.DDLHeader().JobID)
	}
	if res, ok := t.DMLReservation.Get(); ok {
		e.killed = append(e.killed, res.JobID)
		e.killedDML = append(e.killedDML, res.JobID)
	}
}

func (e *jobExpect) check(jobs, tenantJobs, activeDMLJobs, leases, jobData []logentry.Mutation, add func(invariant, format string, args ...any)) {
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
	for _, m := range tenantJobs {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes tenant_job key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			add("TX-2", "deletes tenant_job key %x, which no statement of the batch deletes", m.Key)
		default:
			add("TX-2", "mutates tenant_job key with unexpected mutation %T", m)
		}
	}
	for _, m := range activeDMLJobs {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes active_dml_job key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			add("TX-2", "deletes active_dml_job key %x, which no statement of the batch deletes", m.Key)
		default:
			add("TX-2", "mutates active_dml_job key with unexpected mutation %T", m)
		}
	}
	deletedLease := map[string]bool{}
	for _, m := range leases {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes table_job_lease key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			tableID, _, err := keyspace.DecodeTableJobLeaseKey(m.Key)
			if err != nil {
				add("TX-2", "deletes invalid table_job_lease key %x", m.Key)
				continue
			}
			if !slices.Contains(e.droppedTables, tableID) {
				add("TX-2", "deletes table_job_lease key %x for table %d, which no statement of the batch drops with CASCADE", m.Key, tableID)
				continue
			}
			deletedLease[string(m.Key)] = true
		default:
			add("TX-2", "mutates table_job_lease key with unexpected mutation %T", m)
		}
	}
	for _, lk := range e.leaseDeletes {
		if !deletedLease[lk] {
			add("TX-2", "does not delete live table_job_lease key %x for dropped table", []byte(lk))
		}
	}
	deletedPayload := map[ids.JobID]bool{}
	for _, m := range jobData {
		switch m := m.(type) {
		case logentry.TablePut:
			add("TX-2", "writes job_data key %x, which no statement of the batch writes", m.Key)
		case logentry.TableDelete:
			tn, jid, err := keyspace.DecodeJobPayloadKey(m.Key)
			if err != nil || tn.HasTenant() || !slices.Contains(e.killedDML, jid) {
				add("TX-2", "deletes job_data key %x, which no statement of the batch deletes", m.Key)
				continue
			}
			deletedPayload[jid] = true
		default:
			add("TX-2", "mutates job_data key with unexpected mutation %T", m)
		}
	}
	for _, jid := range e.killedDML {
		if !deletedPayload[jid] {
			add("TX-2", "does not delete job_data payload for killed DML job %s", jid)
		}
	}
}
