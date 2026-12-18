package commitrequest

import "github.com/osmiadb/osmia/internal/format/logentry"

// StreamOpVisitor has one method for each type of StreamOp. A decision that
// differs for each type implements it, so that a new type of StreamOp does
// not compile until each such decision handles it. AcceptStreamOp returns
// the error of the method.
type StreamOpVisitor interface {
	VisitStreamEmit(StreamEmit) error
	VisitStreamTruncate(StreamTruncate) error
	VisitStreamPurgeTenant(StreamPurgeTenant) error
	VisitStreamExpire(StreamExpire) error
	VisitStreamPromote(StreamPromote) error
	VisitStreamCancel(StreamCancel) error
	VisitStreamExtend(StreamExtend) error
	VisitConsumerDeliver(ConsumerDeliver) error
	VisitConsumerSettle(ConsumerSettle) error
	VisitConsumerExpire(ConsumerExpire) error
	VisitConsumerBackfill(ConsumerBackfill) error
	VisitConsumerRedrive(ConsumerRedrive) error
	VisitConsumerDeleteDLQ(ConsumerDeleteDLQ) error
	VisitConsumerSeek(ConsumerSeek) error
	VisitConsumerInsertDLQ(ConsumerInsertDLQ) error
	VisitScheduleFire(ScheduleFire) error
	VisitScheduleLiquidate(ScheduleLiquidate) error
	VisitOutboxEmit(OutboxEmit) error
	VisitOutboxDeliver(OutboxDeliver) error
	VisitOutboxAck(OutboxAck) error
	VisitOutboxRetireDedup(OutboxRetireDedup) error
	VisitOutboxClearPendingRetire(OutboxClearPendingRetire) error
	VisitOutboxDiscard(OutboxDiscard) error
	VisitOutboxDrop(OutboxDrop) error
	VisitOutboxRecordCutoff(OutboxRecordCutoff) error
	VisitOutboxSweep(OutboxSweep) error
	VisitTenantPurge(TenantPurge) error
}

func (o StreamEmit) AcceptStreamOp(v StreamOpVisitor) error     { return v.VisitStreamEmit(o) }
func (o StreamTruncate) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitStreamTruncate(o) }
func (o StreamPurgeTenant) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitStreamPurgeTenant(o)
}
func (o StreamExpire) AcceptStreamOp(v StreamOpVisitor) error     { return v.VisitStreamExpire(o) }
func (o StreamPromote) AcceptStreamOp(v StreamOpVisitor) error    { return v.VisitStreamPromote(o) }
func (o StreamCancel) AcceptStreamOp(v StreamOpVisitor) error     { return v.VisitStreamCancel(o) }
func (o StreamExtend) AcceptStreamOp(v StreamOpVisitor) error     { return v.VisitStreamExtend(o) }
func (o ConsumerDeliver) AcceptStreamOp(v StreamOpVisitor) error  { return v.VisitConsumerDeliver(o) }
func (o ConsumerSettle) AcceptStreamOp(v StreamOpVisitor) error   { return v.VisitConsumerSettle(o) }
func (o ConsumerExpire) AcceptStreamOp(v StreamOpVisitor) error   { return v.VisitConsumerExpire(o) }
func (o ConsumerBackfill) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitConsumerBackfill(o) }
func (o ConsumerRedrive) AcceptStreamOp(v StreamOpVisitor) error  { return v.VisitConsumerRedrive(o) }
func (o ConsumerDeleteDLQ) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitConsumerDeleteDLQ(o)
}
func (o ConsumerSeek) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitConsumerSeek(o) }
func (o ConsumerInsertDLQ) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitConsumerInsertDLQ(o)
}
func (o ScheduleFire) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitScheduleFire(o) }
func (o ScheduleLiquidate) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitScheduleLiquidate(o)
}
func (o OutboxEmit) AcceptStreamOp(v StreamOpVisitor) error    { return v.VisitOutboxEmit(o) }
func (o OutboxDeliver) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitOutboxDeliver(o) }
func (o OutboxAck) AcceptStreamOp(v StreamOpVisitor) error     { return v.VisitOutboxAck(o) }
func (o OutboxRetireDedup) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitOutboxRetireDedup(o)
}
func (o OutboxClearPendingRetire) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitOutboxClearPendingRetire(o)
}
func (o OutboxDiscard) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitOutboxDiscard(o) }
func (o OutboxDrop) AcceptStreamOp(v StreamOpVisitor) error    { return v.VisitOutboxDrop(o) }
func (o OutboxRecordCutoff) AcceptStreamOp(v StreamOpVisitor) error {
	return v.VisitOutboxRecordCutoff(o)
}
func (o OutboxSweep) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitOutboxSweep(o) }
func (o TenantPurge) AcceptStreamOp(v StreamOpVisitor) error { return v.VisitTenantPurge(o) }

func (o StreamEmit) StreamID() (logentry.StreamID, bool)             { return o.Stream, true }
func (o StreamTruncate) StreamID() (logentry.StreamID, bool)         { return o.Stream, true }
func (o StreamPurgeTenant) StreamID() (logentry.StreamID, bool)      { return o.Stream, true }
func (o StreamExpire) StreamID() (logentry.StreamID, bool)           { return o.Stream, true }
func (o StreamPromote) StreamID() (logentry.StreamID, bool)          { return o.Stream, true }
func (o StreamCancel) StreamID() (logentry.StreamID, bool)           { return o.Stream, true }
func (o StreamExtend) StreamID() (logentry.StreamID, bool)           { return o.Stream, true }
func (o ConsumerDeliver) StreamID() (logentry.StreamID, bool)        { return o.Stream, true }
func (o ConsumerSettle) StreamID() (logentry.StreamID, bool)         { return o.Stream, true }
func (o ConsumerExpire) StreamID() (logentry.StreamID, bool)         { return o.Stream, true }
func (o ConsumerBackfill) StreamID() (logentry.StreamID, bool)       { return o.Stream, true }
func (o ConsumerRedrive) StreamID() (logentry.StreamID, bool)        { return o.Stream, true }
func (o ConsumerDeleteDLQ) StreamID() (logentry.StreamID, bool)      { return o.Stream, true }
func (o ConsumerSeek) StreamID() (logentry.StreamID, bool)           { return o.Stream, true }
func (o ConsumerInsertDLQ) StreamID() (logentry.StreamID, bool)      { return o.Stream, true }
func (o ScheduleFire) StreamID() (logentry.StreamID, bool)           { return o.Schedule, true }
func (o ScheduleLiquidate) StreamID() (logentry.StreamID, bool)      { return o.Schedule, true }
func (OutboxEmit) StreamID() (logentry.StreamID, bool)               { return 0, false }
func (o OutboxDeliver) StreamID() (logentry.StreamID, bool)          { return o.Group.Target, true }
func (OutboxAck) StreamID() (logentry.StreamID, bool)                { return 0, false }
func (OutboxRetireDedup) StreamID() (logentry.StreamID, bool)        { return 0, false }
func (OutboxClearPendingRetire) StreamID() (logentry.StreamID, bool) { return 0, false }
func (OutboxDiscard) StreamID() (logentry.StreamID, bool)            { return 0, false }
func (OutboxDrop) StreamID() (logentry.StreamID, bool)               { return 0, false }
func (OutboxRecordCutoff) StreamID() (logentry.StreamID, bool)       { return 0, false }
func (OutboxSweep) StreamID() (logentry.StreamID, bool)              { return 0, false }
func (TenantPurge) StreamID() (logentry.StreamID, bool)              { return 0, false }

func (StreamEmit) IsOutbox() bool               { return false }
func (StreamTruncate) IsOutbox() bool           { return false }
func (StreamPurgeTenant) IsOutbox() bool        { return false }
func (StreamExpire) IsOutbox() bool             { return false }
func (StreamPromote) IsOutbox() bool            { return false }
func (StreamCancel) IsOutbox() bool             { return false }
func (StreamExtend) IsOutbox() bool             { return false }
func (ConsumerDeliver) IsOutbox() bool          { return false }
func (ConsumerSettle) IsOutbox() bool           { return false }
func (ConsumerExpire) IsOutbox() bool           { return false }
func (ConsumerBackfill) IsOutbox() bool         { return false }
func (ConsumerRedrive) IsOutbox() bool          { return false }
func (ConsumerDeleteDLQ) IsOutbox() bool        { return false }
func (ConsumerSeek) IsOutbox() bool             { return false }
func (ConsumerInsertDLQ) IsOutbox() bool        { return false }
func (ScheduleFire) IsOutbox() bool             { return false }
func (ScheduleLiquidate) IsOutbox() bool        { return false }
func (OutboxEmit) IsOutbox() bool               { return true }
func (OutboxDeliver) IsOutbox() bool            { return true }
func (OutboxAck) IsOutbox() bool                { return true }
func (OutboxRetireDedup) IsOutbox() bool        { return true }
func (OutboxClearPendingRetire) IsOutbox() bool { return true }
func (OutboxDiscard) IsOutbox() bool            { return true }
func (OutboxDrop) IsOutbox() bool               { return true }
func (OutboxRecordCutoff) IsOutbox() bool       { return true }
func (OutboxSweep) IsOutbox() bool              { return true }
func (TenantPurge) IsOutbox() bool              { return false }

func (StreamEmit) RunsAlone() bool               { return false }
func (StreamTruncate) RunsAlone() bool           { return false }
func (StreamPurgeTenant) RunsAlone() bool        { return false }
func (StreamExpire) RunsAlone() bool             { return false }
func (StreamPromote) RunsAlone() bool            { return false }
func (StreamCancel) RunsAlone() bool             { return false }
func (StreamExtend) RunsAlone() bool             { return false }
func (ConsumerDeliver) RunsAlone() bool          { return true }
func (ConsumerSettle) RunsAlone() bool           { return false }
func (ConsumerExpire) RunsAlone() bool           { return true }
func (ConsumerBackfill) RunsAlone() bool         { return true }
func (ConsumerRedrive) RunsAlone() bool          { return false }
func (ConsumerDeleteDLQ) RunsAlone() bool        { return false }
func (ConsumerSeek) RunsAlone() bool             { return false }
func (ConsumerInsertDLQ) RunsAlone() bool        { return false }
func (ScheduleFire) RunsAlone() bool             { return true }
func (ScheduleLiquidate) RunsAlone() bool        { return false }
func (OutboxEmit) RunsAlone() bool               { return false }
func (OutboxDeliver) RunsAlone() bool            { return true }
func (OutboxAck) RunsAlone() bool                { return true }
func (OutboxRetireDedup) RunsAlone() bool        { return true }
func (OutboxClearPendingRetire) RunsAlone() bool { return true }
func (OutboxDiscard) RunsAlone() bool            { return true }
func (OutboxDrop) RunsAlone() bool               { return true }
func (OutboxRecordCutoff) RunsAlone() bool       { return true }
func (OutboxSweep) RunsAlone() bool              { return true }
func (TenantPurge) RunsAlone() bool              { return false }

func (StreamEmit) IsTransitionOnly() bool               { return false }
func (StreamTruncate) IsTransitionOnly() bool           { return false }
func (StreamPurgeTenant) IsTransitionOnly() bool        { return false }
func (StreamExpire) IsTransitionOnly() bool             { return true }
func (StreamPromote) IsTransitionOnly() bool            { return true }
func (StreamCancel) IsTransitionOnly() bool             { return false }
func (StreamExtend) IsTransitionOnly() bool             { return false }
func (ConsumerDeliver) IsTransitionOnly() bool          { return true }
func (ConsumerSettle) IsTransitionOnly() bool           { return false }
func (ConsumerExpire) IsTransitionOnly() bool           { return true }
func (ConsumerBackfill) IsTransitionOnly() bool         { return true }
func (ConsumerRedrive) IsTransitionOnly() bool          { return false }
func (ConsumerDeleteDLQ) IsTransitionOnly() bool        { return false }
func (ConsumerSeek) IsTransitionOnly() bool             { return false }
func (ConsumerInsertDLQ) IsTransitionOnly() bool        { return false }
func (ScheduleFire) IsTransitionOnly() bool             { return true }
func (ScheduleLiquidate) IsTransitionOnly() bool        { return false }
func (OutboxEmit) IsTransitionOnly() bool               { return false }
func (OutboxDeliver) IsTransitionOnly() bool            { return true }
func (OutboxAck) IsTransitionOnly() bool                { return true }
func (OutboxRetireDedup) IsTransitionOnly() bool        { return true }
func (OutboxClearPendingRetire) IsTransitionOnly() bool { return true }
func (OutboxDiscard) IsTransitionOnly() bool            { return true }
func (OutboxDrop) IsTransitionOnly() bool               { return true }
func (OutboxRecordCutoff) IsTransitionOnly() bool       { return true }
func (OutboxSweep) IsTransitionOnly() bool              { return true }
func (TenantPurge) IsTransitionOnly() bool              { return false }

func (o StreamEmit) PreEmitExpiry() (StreamLimits, bool)             { return o.Limits, true }
func (StreamTruncate) PreEmitExpiry() (StreamLimits, bool)           { return StreamLimits{}, false }
func (StreamPurgeTenant) PreEmitExpiry() (StreamLimits, bool)        { return StreamLimits{}, false }
func (StreamExpire) PreEmitExpiry() (StreamLimits, bool)             { return StreamLimits{}, false }
func (StreamPromote) PreEmitExpiry() (StreamLimits, bool)            { return StreamLimits{}, false }
func (StreamCancel) PreEmitExpiry() (StreamLimits, bool)             { return StreamLimits{}, false }
func (StreamExtend) PreEmitExpiry() (StreamLimits, bool)             { return StreamLimits{}, false }
func (ConsumerDeliver) PreEmitExpiry() (StreamLimits, bool)          { return StreamLimits{}, false }
func (ConsumerSettle) PreEmitExpiry() (StreamLimits, bool)           { return StreamLimits{}, false }
func (ConsumerExpire) PreEmitExpiry() (StreamLimits, bool)           { return StreamLimits{}, false }
func (ConsumerBackfill) PreEmitExpiry() (StreamLimits, bool)         { return StreamLimits{}, false }
func (ConsumerRedrive) PreEmitExpiry() (StreamLimits, bool)          { return StreamLimits{}, false }
func (ConsumerDeleteDLQ) PreEmitExpiry() (StreamLimits, bool)        { return StreamLimits{}, false }
func (ConsumerSeek) PreEmitExpiry() (StreamLimits, bool)             { return StreamLimits{}, false }
func (ConsumerInsertDLQ) PreEmitExpiry() (StreamLimits, bool)        { return StreamLimits{}, false }
func (ScheduleFire) PreEmitExpiry() (StreamLimits, bool)             { return StreamLimits{}, false }
func (ScheduleLiquidate) PreEmitExpiry() (StreamLimits, bool)        { return StreamLimits{}, false }
func (OutboxEmit) PreEmitExpiry() (StreamLimits, bool)               { return StreamLimits{}, false }
func (o OutboxDeliver) PreEmitExpiry() (StreamLimits, bool)          { return o.Limits, true }
func (OutboxAck) PreEmitExpiry() (StreamLimits, bool)                { return StreamLimits{}, false }
func (OutboxRetireDedup) PreEmitExpiry() (StreamLimits, bool)        { return StreamLimits{}, false }
func (OutboxClearPendingRetire) PreEmitExpiry() (StreamLimits, bool) { return StreamLimits{}, false }
func (OutboxDiscard) PreEmitExpiry() (StreamLimits, bool)            { return StreamLimits{}, false }
func (OutboxDrop) PreEmitExpiry() (StreamLimits, bool)               { return StreamLimits{}, false }
func (OutboxRecordCutoff) PreEmitExpiry() (StreamLimits, bool)       { return StreamLimits{}, false }
func (OutboxSweep) PreEmitExpiry() (StreamLimits, bool)              { return StreamLimits{}, false }
func (TenantPurge) PreEmitExpiry() (StreamLimits, bool)              { return StreamLimits{}, false }

func (StreamEmit) AssignsEmit() bool               { return true }
func (StreamTruncate) AssignsEmit() bool           { return false }
func (StreamPurgeTenant) AssignsEmit() bool        { return false }
func (StreamExpire) AssignsEmit() bool             { return false }
func (StreamPromote) AssignsEmit() bool            { return false }
func (StreamCancel) AssignsEmit() bool             { return false }
func (StreamExtend) AssignsEmit() bool             { return false }
func (ConsumerDeliver) AssignsEmit() bool          { return false }
func (ConsumerSettle) AssignsEmit() bool           { return false }
func (ConsumerExpire) AssignsEmit() bool           { return false }
func (ConsumerBackfill) AssignsEmit() bool         { return false }
func (ConsumerRedrive) AssignsEmit() bool          { return false }
func (ConsumerDeleteDLQ) AssignsEmit() bool        { return false }
func (ConsumerSeek) AssignsEmit() bool             { return false }
func (ConsumerInsertDLQ) AssignsEmit() bool        { return true }
func (ScheduleFire) AssignsEmit() bool             { return false }
func (ScheduleLiquidate) AssignsEmit() bool        { return false }
func (OutboxEmit) AssignsEmit() bool               { return true }
func (OutboxDeliver) AssignsEmit() bool            { return false }
func (OutboxAck) AssignsEmit() bool                { return false }
func (OutboxRetireDedup) AssignsEmit() bool        { return false }
func (OutboxClearPendingRetire) AssignsEmit() bool { return false }
func (OutboxDiscard) AssignsEmit() bool            { return false }
func (OutboxDrop) AssignsEmit() bool               { return false }
func (OutboxRecordCutoff) AssignsEmit() bool       { return false }
func (OutboxSweep) AssignsEmit() bool              { return false }
func (TenantPurge) AssignsEmit() bool              { return false }

func (StreamEmit) isStreamOp()               {}
func (StreamTruncate) isStreamOp()           {}
func (StreamPurgeTenant) isStreamOp()        {}
func (StreamExpire) isStreamOp()             {}
func (StreamPromote) isStreamOp()            {}
func (StreamCancel) isStreamOp()             {}
func (StreamExtend) isStreamOp()             {}
func (ConsumerDeliver) isStreamOp()          {}
func (ConsumerSettle) isStreamOp()           {}
func (ConsumerExpire) isStreamOp()           {}
func (ConsumerBackfill) isStreamOp()         {}
func (ConsumerRedrive) isStreamOp()          {}
func (ConsumerDeleteDLQ) isStreamOp()        {}
func (ConsumerSeek) isStreamOp()             {}
func (ConsumerInsertDLQ) isStreamOp()        {}
func (ScheduleFire) isStreamOp()             {}
func (ScheduleLiquidate) isStreamOp()        {}
func (OutboxEmit) isStreamOp()               {}
func (OutboxDeliver) isStreamOp()            {}
func (OutboxAck) isStreamOp()                {}
func (OutboxRetireDedup) isStreamOp()        {}
func (OutboxClearPendingRetire) isStreamOp() {}
func (OutboxDiscard) isStreamOp()            {}
func (OutboxDrop) isStreamOp()               {}
func (OutboxRecordCutoff) isStreamOp()       {}
func (OutboxSweep) isStreamOp()              {}
func (TenantPurge) isStreamOp()              {}
