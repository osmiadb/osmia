package commitrequest

// DiskFullPolicy declares how a writing Request behaves when free disk space is
// below disk_write_stop_bytes. The zero value (DiskFullPolicyUnset) is
// deliberately distinct from DiskFullAllowInternal so callers cannot bypass
// DISK_FULL gating accidentally.
type DiskFullPolicy uint8

const (
	// DiskFullPolicyUnset is the fail-closed zero value indicating that the
	// caller did not stamp an explicit policy.
	DiskFullPolicyUnset DiskFullPolicy = iota
	// DiskFullAllowInternal admits internal maintenance, transition, and
	// erasure commits using the reserved disk margin.
	DiskFullAllowInternal
	// DiskFullAdmitClient admits client operations guaranteed to reclaim space
	// or stop further growth (TRUNCATE, DROP, PURGE TENANT, CANCEL,
	// DROP OUTBOX, settlements, scheduled event deadline extensions, and tenant fences).
	DiskFullAdmitClient
	// DiskFullRejectClient rejects the commit with DISK_FULL while free disk
	// space is below disk_write_stop_bytes.
	DiskFullRejectClient
)

// String returns a readable name for p.
func (p DiskFullPolicy) String() string {
	switch p {
	case DiskFullPolicyUnset:
		return "unset"
	case DiskFullAllowInternal:
		return "allow_internal"
	case DiskFullAdmitClient:
		return "admit_client"
	case DiskFullRejectClient:
		return "reject_client"
	default:
		return "unknown"
	}
}

// StrictestDiskFullPolicy returns the stricter of a and b, treating
// DiskFullRejectClient > DiskFullAdmitClient > DiskFullAllowInternal.
// An unset or unknown policy dominates valid policies so callers fail closed.
func StrictestDiskFullPolicy(a, b DiskFullPolicy) DiskFullPolicy {
	if diskFullRank(b) > diskFullRank(a) {
		return b
	}
	return a
}

func diskFullRank(p DiskFullPolicy) int {
	switch p {
	case DiskFullAllowInternal:
		return 1
	case DiskFullAdmitClient:
		return 2
	case DiskFullRejectClient:
		return 3
	case DiskFullPolicyUnset:
		return 4
	default:
		return 4
	}
}

// DefaultDiskFullPolicy resolves the disk-full policy for a pure StreamOp
// request by combining every StreamOp's compile-time policy under
// StrictestDiskFullPolicy. It returns DiskFullPolicyUnset when ops is empty.
func DefaultDiskFullPolicy(ops []StreamOp) DiskFullPolicy {
	if len(ops) == 0 {
		return DiskFullPolicyUnset
	}
	out := ops[0].DefaultDiskFullPolicy()
	for _, op := range ops[1:] {
		out = StrictestDiskFullPolicy(out, op.DefaultDiskFullPolicy())
	}
	return out
}

func (StreamEmit) DefaultDiskFullPolicy() DiskFullPolicy        { return DiskFullRejectClient }
func (StreamTruncate) DefaultDiskFullPolicy() DiskFullPolicy    { return DiskFullAdmitClient }
func (StreamPurgeTenant) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAdmitClient }
func (StreamExpire) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullAllowInternal }
func (StreamPromote) DefaultDiskFullPolicy() DiskFullPolicy     { return DiskFullAllowInternal }
func (StreamCancel) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullAdmitClient }
func (StreamExtend) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullAdmitClient }
func (ConsumerDeliver) DefaultDiskFullPolicy() DiskFullPolicy   { return DiskFullAllowInternal }
func (ConsumerSettle) DefaultDiskFullPolicy() DiskFullPolicy    { return DiskFullAdmitClient }
func (ConsumerExpire) DefaultDiskFullPolicy() DiskFullPolicy    { return DiskFullAllowInternal }
func (ConsumerBackfill) DefaultDiskFullPolicy() DiskFullPolicy  { return DiskFullAllowInternal }
func (ConsumerRedrive) DefaultDiskFullPolicy() DiskFullPolicy   { return DiskFullRejectClient }
func (ConsumerDeleteDLQ) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullRejectClient }
func (ConsumerSeek) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullRejectClient }
func (ConsumerInsertDLQ) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullRejectClient }
func (ScheduleFire) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullAllowInternal }
func (ScheduleLiquidate) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAllowInternal }
func (OutboxEmit) DefaultDiskFullPolicy() DiskFullPolicy        { return DiskFullRejectClient }
func (OutboxDeliver) DefaultDiskFullPolicy() DiskFullPolicy     { return DiskFullRejectClient }
func (OutboxAck) DefaultDiskFullPolicy() DiskFullPolicy         { return DiskFullAllowInternal }
func (OutboxRetireDedup) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAllowInternal }
func (OutboxClearPendingRetire) DefaultDiskFullPolicy() DiskFullPolicy {
	return DiskFullAllowInternal
}
func (OutboxDiscard) DefaultDiskFullPolicy() DiskFullPolicy      { return DiskFullAllowInternal }
func (OutboxDrop) DefaultDiskFullPolicy() DiskFullPolicy         { return DiskFullAdmitClient }
func (OutboxRecordCutoff) DefaultDiskFullPolicy() DiskFullPolicy { return DiskFullAllowInternal }
func (OutboxSweep) DefaultDiskFullPolicy() DiskFullPolicy        { return DiskFullAllowInternal }
func (TenantPurge) DefaultDiskFullPolicy() DiskFullPolicy        { return DiskFullAdmitClient }
