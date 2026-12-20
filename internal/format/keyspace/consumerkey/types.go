package consumerkey

// EnqueueSeq orders events sharing a QueuedAt timestamp in a Consumer's
// delivery queue. It starts from an event's stream sequence number and advances
// via NextEnqueueSeq when an event is redriven from the DLQ.
type EnqueueSeq uint64
