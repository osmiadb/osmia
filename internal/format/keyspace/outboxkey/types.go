package outboxkey

// HourBucket is an hour index since the Unix epoch used to partition
// outbox_payload, retired_dedup, and outbox hour-count keys.
type HourBucket uint64
